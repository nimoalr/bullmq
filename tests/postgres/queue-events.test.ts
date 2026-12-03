import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import { randomUUID } from 'node:crypto';
import { Pool } from 'pg';
import { createPostgresBackend, PostgresQueueBackend } from '../../src';
import type { PgNotification } from '../../src/postgres/pg-types';
import { getPostgresUrl } from './utils/postgres-url';

/**
 * `readEvents` reads the stream and, when it is empty, waits for a NOTIFY on
 * the events channel. An event published between that read and the wait
 * must still wake it: otherwise QueueEvents only sees the event at its next
 * poll, up to `blockingTimeout` later.
 */
describe('PostgreSQL readEvents', () => {
  const url = getPostgresUrl();
  // Dedicated schema so this file is isolated from the other suites.
  const schema = 'bullmq_read_events_test';
  let pool: Pool;

  beforeAll(async () => {
    pool = new Pool({ connectionString: url });
    await pool.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
  });

  afterAll(async () => {
    await pool.end();
  });

  it('wakes up for an event published right after an empty read', async () => {
    const queueName = `events-${randomUUID()}`;
    const backend = createPostgresBackend(queueName, {
      connection: { connectionString: url, schema, migrate: true },
    }) as PostgresQueueBackend;
    try {
      await backend.waitUntilReady();
      // A first read subscribes the listen client, as for any read after the
      // first one of a QueueEvents.
      await backend.readEvents('$', 1);
      const listenClient = await backend.connection.getListenClient();

      // Publish an event as soon as the next read of the stream comes back
      // empty, and only return once its NOTIFY reached the listen client.
      const fetchEvents = (backend as any).fetchEvents.bind(backend);
      let published = false;
      vi.spyOn(backend as any, 'fetchEvents').mockImplementation(
        async (cursor: unknown) => {
          const events = await fetchEvents(cursor);
          if (!published && events.length === 0) {
            published = true;
            const delivered = new Promise<void>(resolve => {
              const onNotify = (msg: PgNotification) => {
                if (
                  msg.channel === 'bullmq_events' &&
                  msg.payload === queueName
                ) {
                  listenClient.removeListener('notification', onNotify);
                  resolve();
                }
              };
              listenClient.on('notification', onNotify);
            });
            await backend.publishEvent({ event: 'custom', value: '1' }, 100);
            await delivered;
          }
          return events;
        },
      );

      const blockTimeout = 5_000;
      const start = Date.now();
      const result = await backend.readEvents('$', blockTimeout);
      const elapsed = Date.now() - start;

      expect(published).toBe(true);
      expect(JSON.stringify(result)).toContain('custom');
      expect(elapsed).toBeLessThan(blockTimeout / 2);
    } finally {
      vi.restoreAllMocks();
      await backend.close();
    }
  });
});
