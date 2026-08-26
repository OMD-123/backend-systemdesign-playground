/**
 * Day 07: URL Shortener Service
 * 
 * Features:
 * - Generate short URLs from long URLs
 * - Base62 encoding for compact IDs
 * - Redis-backed storage
 * - Analytics/tracking for each short URL
 * - Custom shortcodes support
 */

import { Redis } from 'ioredis';
import { randomBytes } from 'crypto';

// Lua scripts for atomic operations
const INCREMENT_SCRIPT = `
local current = redis.call('incr', KEYS[1])
return current
`;

const STORE_SCRIPT = `
if redis.call('exists', KEYS[1]) == 1 then
    return 0
else
    redis.call('set', KEYS[1], ARGV[1], 'px', ARGV[2])
    redis.call('set', KEYS[2], KEYS[1], 'px', ARGV[2])
    return 1
end
`;

const INCREMENT_CLICK_SCRIPT = `
local clicks = redis.call('hincrby', KEYS[1], 'clicks', 1)
redis.call('hincrby', KEYS[1], 'last_clicked', ARGV[1])
return clicks
`;

const CUSTOM_STORE_SCRIPT = `
if redis.call('exists', KEYS[1]) == 1 then
    return 0
else
    redis.call('set', KEYS[1], ARGV[1], 'px', ARGV[2])
    redis.call('set', KEYS[2], KEYS[1], 'px', ARGV[2])
    redis.call('hset', KEYS[3], ARGV[3], ARGV[4])
    return 1
end
`;

interface URLShortenerConfig {
    ttlMs?: number;          // TTL in milliseconds (default: 1 year)
    prefix?: string;         // Key prefix (default: "url")
}

interface URLMapping {
    original: string;
    createdAt: number;
    clicks: number;
    lastClicked?: number;
    customSlug?: string;
}

interface ShortenOptions {
    customSlug?: string;
    ttlMs?: number;
}

interface Stats {
    original: string;
    createdAt: number;
    clicks: number;
    lastClicked?: number;
    isCustom: boolean;
}

/**
 * Base62 encoding/decoding utilities
 */
const BASE62_CHARS = '0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ';

function encodeBase62(num: number | bigint): string {
    if (num === 0) return '0';
    
    let result = '';
    let n = typeof num === 'number' ? BigInt(num) : num;
    
    while (n > 0) {
        const remainder = Number(n % 62n);
        result = BASE62_CHARS[remainder] + result;
        n = n / 62n;
    }
    
    return result;
}

function decodeBase62(str: string): number {
    let num = 0;
    for (const char of str) {
        const index = BASE62_CHARS.indexOf(char);
        if (index === -1) throw new Error(`Invalid base62 character: ${char}`);
        num = num * 62 + index;
    }
    return num;
}

/**
 * Generate a random, collision-resilient short ID
 */
function generateShortId(length: number = 7): string {
    let result = '';
    const chars = BASE62_CHARS;
    
    for (let i = 0; i < length; i++) {
        const index = Math.floor(Math.random() * 62);
        result += chars[index];
    }
    
    return result;
}

/**
 * URL Shortener Service
 */
export class URLShortener {
    private client: Redis;
    private config: Required<URLShortenerConfig>;
    private storeScriptSha?: string;
    private customStoreScriptSha?: string;
    private statsScriptSha?: string;

    constructor(client: Redis, config: URLShortenerConfig = {}) {
        this.client = client;
        this.config = {
            ttlMs: config.ttlMs ?? 365 * 24 * 60 * 60 * 1000, // 1 year default
            prefix: config.prefix ?? 'url',
        };
    }

    /**
     * Load Lua scripts into Redis
     */
    async initialize(): Promise<void> {
        this.storeScriptSha = await this.client.script('load', STORE_SCRIPT);
        this.customStoreScriptSha = await this.client.script('load', CUSTOM_STORE_SCRIPT);
        this.statsScriptSha = await this.client.script('load', INCREMENT_CLICK_SCRIPT);
    }

    /**
     * Generate a short URL for a long URL
     */
    async shorten(url: string, options: ShortenOptions = {}): Promise<string> {
        const { customSlug, ttlMs } = options;
        const ttl = ttlMs ?? this.config.ttlMs;
        const shortId = customSlug ?? generateShortId();
        const keyOriginal = `${this.config.prefix}:o:${shortId}`;
        const keyShort = `${this.config.prefix}:s:${shortId}`;

        if (customSlug) {
            // Use custom store script for custom slugs
            const count = await this.client.script(
                'evalsha',
                this.customStoreScriptSha!,
                3,
                keyOriginal,
                keyShort,
                `${this.config.prefix}:meta:${shortId}`,
                url,
                Date.now().toString(),
                ttl.toString()
            );

            if (count === 0) {
                throw new Error(`Custom slug "${customSlug}" is already taken`);
            }
        } else {
            // Generate new ID
            const id = await this.client.script('evalsha', INCREMENT_SCRIPT, 1, `${this.config.prefix}:counter`);
            const shortIdFromCounter = encodeBase62(id);
            const fullShortId = shortIdFromCounter;

            const count = await this.client.script(
                'evalsha',
                this.storeScriptSha!,
                2,
                keyOriginal,
                keyShort,
                url,
                ttl.toString()
            );

            if (count === 0) {
                // Collision - retry
                return this.shorten(url, options);
            }
        }

        // Build metadata
        await this.client.hset(`${this.config.prefix}:meta:${shortId}`, {
            original: url,
            createdAt: Date.now().toString(),
            clicks: '0',
        });
        await this.client.pexpire(`${this.config.prefix}:meta:${shortId}`, ttl);

        return shortId;
    }

    /**
     * Resolve a short ID to the original URL
     */
    async resolve(shortId: string): Promise<string | null> {
        const keyOriginal = `${this.config.prefix}:o:${shortId}`;
        return this.client.get(keyOriginal);
    }

    /**
     * Track a click on a short URL
     */
    async trackClick(shortId: string): Promise<number> {
        const keyMeta = `${this.config.prefix}:meta:${shortId}`;
        const clicks = await this.client.script(
            'evalsha',
            this.statsScriptSha!,
            1,
            keyMeta,
            Date.now().toString()
        );
        return clicks;
    }

    /**
     * Get statistics for a short URL
     */
    async getStats(shortId: string): Promise<Stats | null> {
        const keyMeta = `${this.config.prefix}:meta:${shortId}`;
        const data = await this.client.hgetall(keyMeta);

        if (!data || Object.keys(data).length === 0) {
            return null;
        }

        const hasCustom = await this.client.exists(`${this.config.prefix}:o:${shortId}`);

        return {
            original: data.original ?? '',
            createdAt: parseInt(data.createdAt ?? '0'),
            clicks: parseInt(data.clicks ?? '0'),
            lastClicked: data.lastClicked ? parseInt(data.lastClicked) : undefined,
            isCustom: !!hasCustom,
        };
    }

    /**
     * Delete a short URL mapping
     */
    async delete(shortId: string): Promise<boolean> {
        const pipeline = this.client.multi();
        pipeline.del(`${this.config.prefix}:o:${shortId}`);
        pipeline.del(`${this.config.prefix}:s:${shortId}`);
        pipeline.del(`${this.config.prefix}:meta:${shortId}`);
        
        const results = await pipeline.exec();
        return results.every(r => r?.[1] > 0);
    }

    /**
     * Check if a short URL exists
     */
    async exists(shortId: string): Promise<boolean> {
        const exists = await this.client.exists(`${this.config.prefix}:o:${shortId}`);
        return exists === 1;
    }
}

// Convenience async context for using without initialization
let shortenerInstance: URLShortener | null = null;

export function getURLShortener(client: Redis, config?: URLShortenerConfig): URLShortener {
    if (!shortenerInstance) {
        shortenerInstance = new URLShortener(client, config);
    }
    return shortenerInstance;
}

// Run function for easy integration
export async function run(
    client: Redis,
    originalUrl: string,
    options: ShortenOptions = {}
): Promise<{ shortUrl: string; stats: Stats }> {
    const shortener = getURLShortener(client);
    
    const shortId = await shortener.shorten(originalUrl, options);
    const stats = await shortener.getStats(shortId);
    
    if (!stats) {
        throw new Error('Failed to generate stats');
    }

    return {
        shortUrl: `http://localhost:3000/s/${shortId}`,
        stats,
    };
}