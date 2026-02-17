import { PostgresSaver as BasePostgresSaver } from "@langchain/langgraph-checkpoint-postgres";
import {
  WRITES_IDX_MAP,
  type Checkpoint,
  type ChannelVersions,
  type PendingWrite,
  type SerializerProtocol,
} from "@langchain/langgraph-checkpoint";
import type { RunnableConfig } from "@langchain/core/runnables";
import pg from "pg";

/**
 * Build schema-qualified extra migrations and SQL statements.
 */
function buildExtraMigrations(schema: string) {
  const t = {
    checkpoints: `${schema}.checkpoints`,
    checkpoint_blobs: `${schema}.checkpoint_blobs`,
    checkpoint_writes: `${schema}.checkpoint_writes`,
    checkpoint_migrations: `${schema}.checkpoint_migrations`,
  };

  const migrations = [
    // Migration 5: no-op (version alignment with Python)
    `SELECT 1;`,
    // Migration 6: index on checkpoints.thread_id
    `CREATE INDEX IF NOT EXISTS checkpoints_thread_id_idx ON ${t.checkpoints}(thread_id);`,
    // Migration 7: index on checkpoint_blobs.thread_id
    `CREATE INDEX IF NOT EXISTS checkpoint_blobs_thread_id_idx ON ${t.checkpoint_blobs}(thread_id);`,
    // Migration 8: index on checkpoint_writes.thread_id
    `CREATE INDEX IF NOT EXISTS checkpoint_writes_thread_id_idx ON ${t.checkpoint_writes}(thread_id);`,
    // Migration 9: add task_path column
    `ALTER TABLE ${t.checkpoint_writes} ADD COLUMN IF NOT EXISTS task_path TEXT NOT NULL DEFAULT '';`,
  ];

  const upsertWritesSql = `INSERT INTO ${t.checkpoint_writes}
    (thread_id, checkpoint_ns, checkpoint_id, task_id, idx, channel, type, blob, task_path)
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
    ON CONFLICT (thread_id, checkpoint_ns, checkpoint_id, task_id, idx) DO UPDATE SET
      channel = EXCLUDED.channel,
      type = EXCLUDED.type,
      blob = EXCLUDED.blob,
      task_path = EXCLUDED.task_path;`;

  const insertWritesSql = `INSERT INTO ${t.checkpoint_writes}
    (thread_id, checkpoint_ns, checkpoint_id, task_id, idx, channel, type, blob, task_path)
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
    ON CONFLICT (thread_id, checkpoint_ns, checkpoint_id, task_id, idx) DO NOTHING`;

  return { migrations, upsertWritesSql, insertWritesSql, migrationsTable: t.checkpoint_migrations };
}

interface PostgresSaverOptions {
  schema?: string;
}

/**
 * Drop-in replacement for `@langchain/langgraph-checkpoint-postgres` PostgresSaver
 * with Python parity fixes:
 *
 * - Migrations 5-9 (thread_id indexes + task_path column)
 * - `putWrites()` with task_path support
 * - `getNextVersion()` with globally unique string versions (fixes branching bug #1812)
 * - Write-side inline primitive optimization (Python cross-compat)
 * - Read-side inline primitive merging from checkpoint JSONB
 *
 * @see https://github.com/langchain-ai/langgraphjs/issues/1812
 */
export class PostgresSaver extends BasePostgresSaver {
  private readonly _pool: pg.Pool;
  private readonly _extraSql: ReturnType<typeof buildExtraMigrations>;
  private _extraMigrationsApplied = false;

  constructor(
    pool: pg.Pool,
    serde?: SerializerProtocol,
    options?: PostgresSaverOptions
  ) {
    super(pool, serde, options);
    this._pool = pool;
    this._extraSql = buildExtraMigrations(options?.schema ?? "public");
  }

  static override fromConnString(
    connString: string,
    options?: PostgresSaverOptions
  ): PostgresSaver {
    const pool = new pg.Pool({ connectionString: connString });
    return new PostgresSaver(pool, undefined, options);
  }

  /**
   * Run base setup + extra migrations 5-9 for task_path support.
   */
  async setup(): Promise<void> {
    await super.setup();
    if (this._extraMigrationsApplied) return;

    const client = await this._pool.connect();
    try {
      for (let i = 0; i < this._extraSql.migrations.length; i++) {
        const version = i + 5; // migrations 5-9
        const { rows } = await client.query(
          `SELECT v FROM ${this._extraSql.migrationsTable} WHERE v = $1`,
          [version]
        );
        if (rows.length === 0) {
          await client.query("BEGIN");
          try {
            await client.query(this._extraSql.migrations[i]);
            await client.query(
              `INSERT INTO ${this._extraSql.migrationsTable} (v) VALUES ($1)`,
              [version]
            );
            await client.query("COMMIT");
          } catch (e) {
            await client.query("ROLLBACK");
            throw e;
          }
        }
      }
      this._extraMigrationsApplied = true;
    } finally {
      client.release();
    }
  }

  /**
   * Override putWrites to include task_path column.
   */
  async putWrites(
    config: RunnableConfig,
    writes: PendingWrite[],
    taskId: string,
    taskPath: string = ""
  ): Promise<void> {
    const query = writes.every((w) => w[0] in WRITES_IDX_MAP)
      ? this._extraSql.upsertWritesSql
      : this._extraSql.insertWritesSql;

    const threadId = config.configurable?.thread_id;
    const checkpointNs = config.configurable?.checkpoint_ns ?? "";
    const checkpointId = config.configurable?.checkpoint_id;

    const dumpedWrites = await Promise.all(
      writes.map(async ([channel, value], idx) => {
        const [type, serializedValue] = await this.serde.dumpsTyped(value);
        return [
          threadId,
          checkpointNs,
          checkpointId,
          taskId,
          WRITES_IDX_MAP[channel] ?? idx,
          channel,
          type,
          new Uint8Array(serializedValue),
          taskPath,
        ];
      })
    );

    const client = await this._pool.connect();
    try {
      await client.query("BEGIN");
      for (const dumpedWrite of dumpedWrites) {
        await client.query(query, dumpedWrite);
      }
      await client.query("COMMIT");
    } catch (error) {
      await client.query("ROLLBACK");
      throw error;
    } finally {
      client.release();
    }
  }

  /**
   * Generate globally unique version IDs using zero-padded counter + random hash.
   * This fixes the branching bug where integer versions collide across branches.
   *
   * @see https://github.com/langchain-ai/langgraphjs/issues/1812
   */
  // @ts-expect-error - Intentional wider return type: string versions fix branching collisions
  getNextVersion(current: string | number | undefined): string | number {
    if (current === undefined) {
      return `${"0".repeat(31)}1.${Math.random().toString().slice(2, 18).padEnd(16, "0")}`;
    }
    const currentStr = String(current);
    const currentV = parseInt(currentStr.split(".")[0], 10) || 0;
    const nextV = currentV + 1;
    const nextH = Math.random().toString().slice(2, 18).padEnd(16, "0");
    return `${String(nextV).padStart(32, "0")}.${nextH}`;
  }

  /**
   * Override _dumpCheckpoint to store primitive channel_values inline in the
   * checkpoint JSONB column. Complex values are still stored in checkpoint_blobs.
   */
  protected _dumpCheckpoint(checkpoint: Checkpoint) {
    const serialized: Record<string, unknown> = { ...checkpoint };
    const inlinePrimitives: Record<string, unknown> = {};
    if (checkpoint.channel_values) {
      for (const [key, value] of Object.entries(checkpoint.channel_values)) {
        if (
          value === null ||
          typeof value === "string" ||
          typeof value === "number" ||
          typeof value === "boolean"
        ) {
          inlinePrimitives[key] = value;
        }
      }
    }
    serialized.channel_values = inlinePrimitives;
    return serialized;
  }

  /**
   * Override _dumpBlobs to skip primitive values (stored inline in checkpoint JSONB).
   */
  protected async _dumpBlobs(
    threadId: string,
    checkpointNs: string,
    values: Record<string, unknown>,
    versions: ChannelVersions
  ): Promise<
    [string, string, string, string, string, Uint8Array | undefined][]
  > {
    if (Object.keys(versions).length === 0) {
      return [];
    }
    const results: [string, string, string, string, string, Uint8Array | undefined][] = [];
    for (const [k, ver] of Object.entries(versions)) {
      if (k in values) {
        const v = values[k];
        if (
          v === null ||
          typeof v === "string" ||
          typeof v === "number" ||
          typeof v === "boolean"
        ) {
          continue;
        }
      }
      const [type, value] =
        k in values
          ? await this.serde.dumpsTyped(values[k])
          : ["empty", null];
      results.push([
        threadId,
        checkpointNs,
        k,
        ver.toString(),
        type,
        value ? new Uint8Array(value) : undefined,
      ]);
    }
    return results;
  }

  /**
   * Override _loadCheckpoint to merge inline primitives from checkpoint JSONB.
   * This handles Python-written checkpoints and our own inline primitives.
   */
  protected async _loadCheckpoint(
    checkpoint: Omit<Checkpoint, "pending_sends" | "channel_values"> & {
      channel_values?: Record<string, unknown>;
    },
    channelValues: [Uint8Array, Uint8Array, Uint8Array][]
  ): Promise<Checkpoint> {
    return {
      ...checkpoint,
      channel_values: {
        ...(checkpoint.channel_values || {}),
        ...(await this._loadBlobs(channelValues)),
      },
    };
  }
}

export default PostgresSaver;
