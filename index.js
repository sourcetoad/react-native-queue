/**
 *
 * Bootstrap.
 *
 * @module ReactNativeQueue
 */

import QueueFactory from './Models/Queue';
import Database from './config/Database';
import { migrateLegacyRealmQueue } from './config/legacyRealmMigration';

/**
 * Create a queue, importing any jobs left behind by the Realm-backed 3.x releases first.
 *
 * @return {Promise<Queue>} - A queue instance.
 */
export default async function queueFactory() {
  const queue = await QueueFactory();
  await migrateLegacyRealmQueue(Database.getInstance());

  return queue;
}
