import { createHash, randomUUID } from 'node:crypto';

export interface Conversation {
	id: string;
	createdAt: number;
	/** Preserved only when migrating an existing Memory key. */
	sessionId?: string;
}
export interface RoutingState {
	activeEntrypointId?: string;
	selectionRevision: number;
	conversations: Record<string, Conversation>;
}
export interface ControlResult {
	action: 'select' | 'new' | 'error';
	changed: boolean;
	message: string;
}

export function scopeKey(parts: string[]): string {
	return createHash('sha256').update(JSON.stringify(parts)).digest('hex');
}
export function memoryKey(scope: string, conversation: Conversation): string {
	return conversation.sessionId ?? `wx:v2:${scopeKey([scope, conversation.id])}`;
}
export function createConversation(now = Date.now()): Conversation {
	return { id: randomUUID(), createdAt: now };
}
const RESERVED = new Set(['/new', '/sessions', '/reset', '/switch', '/route']);
export function isValidEntryCommand(command: string): boolean {
	return /^\/[a-z][a-z0-9_]{0,31}$/.test(command) && !RESERVED.has(command);
}
