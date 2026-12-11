/**
 * Error types shared by the content restoration and HTTP layers.
 * Kept in a leaf module so `content.ts` and `segments.ts` can both throw them
 * without a circular import.
 */
import type { VersionMeta } from './store';

export class VersionUnreadableError extends Error {
  constructor(
    public readonly meta: VersionMeta,
    message?: string,
  ) {
    super(message ?? `version ${meta.versionId} is ${meta.status}${meta.reason ? `: ${meta.reason}` : ''}`);
    this.name = 'VersionUnreadableError';
  }
}

export class VersionNotFoundError extends Error {
  constructor(
    public readonly archiveId: string,
    public readonly versionId: number,
  ) {
    super(`archive ${archiveId} version ${versionId} not found`);
    this.name = 'VersionNotFoundError';
  }
}
