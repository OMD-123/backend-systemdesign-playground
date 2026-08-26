/**
 * Tests for Day 07: URL Shortener Service
 */

import { describe, it, expect, beforeAll, afterAll } from '@jest/globals';
import { Redis } from 'ioredis-mock';
import { URLShortener, run } from './service.js';

describe('URLShortener', () => {
    let shortener: URLShortener;
    let client: Redis;

    beforeAll(async () => {
        client = new Redis();
        shortener = new URLShortener(client as any);
        await shortener.initialize();
    });

    afterAll(async () => {
        await client.quit();
    });

    describe('shorten', () => {
        it('should generate a short URL for a long URL', async () => {
            const longUrl = 'https://example.com/very/long/path';
            const shortId = await shortener.shorten(longUrl);
            
            expect(shortId).toBeDefined();
            expect(shortId.length).toBeGreaterThan(0);
            
            const original = await shortener.resolve(shortId);
            expect(original).toBe(longUrl);
        });

        it('should support custom slugs', async () => {
            const longUrl = 'https://github.com/omd44/portfolio';
            const customSlug = 'my-portfolio-2024';
            
            const shortId = await shortener.shorten(longUrl, { customSlug });
            expect(shortId).toBe(customSlug);
            
            const original = await shortener.resolve(shortId);
            expect(original).toBe(longUrl);
        });

        it('should throw error for duplicate custom slug', async () => {
            const longUrl1 = 'https://example.com/first';
            const longUrl2 = 'https://example.com/second';
            const customSlug = 'taken-slug';
            
            await shortener.shorten(longUrl1, { customSlug });
            
            await expect(
                shortener.shorten(longUrl2, { customSlug })
            ).rejects.toThrow(/already taken/);
        });

        it('should use custom TTL', async () => {
            const longUrl = 'https://example.com/temporary';
            const customTtl = 5000; // 5 seconds
            
            const shortId = await shortener.shorten(longUrl, { ttlMs: customTtl });
            
            // Should work immediately
            const original = await shortener.resolve(shortId);
            expect(original).toBe(longUrl);
        });
    });

    describe('resolve', () => {
        it('should return null for non-existent short ID', async () => {
            const result = await shortener.resolve('nonexistent123');
            expect(result).toBeNull();
        });

        it('should return original URL for valid short ID', async () => {
            const longUrl = 'https://example.com/test';
            const shortId = await shortener.shorten(longUrl);
            
            const result = await shortener.resolve(shortId);
            expect(result).toBe(longUrl);
        });
    });

    describe('trackClick', () => {
        it('should increment click count', async () => {
            const longUrl = 'https://example.com/click-test';
            const shortId = await shortener.shorten(longUrl);
            
            let clicks = await shortener.trackClick(shortId);
            expect(clicks).toBe(1);
            
            clicks = await shortener.trackClick(shortId);
            expect(clicks).toBe(2);
        });

        it('should update last clicked timestamp', async () => {
            const longUrl = 'https://example.com/timestamp-test';
            const shortId = await shortener.shorten(longUrl);
            
            await new Promise(resolve => setTimeout(resolve, 10));
            await shortener.trackClick(shortId);
            
            const stats = await shortener.getStats(shortId);
            expect(stats?.lastClicked).toBeGreaterThan(0);
        });
    });

    describe('getStats', () => {
        it('should return correct statistics', async () => {
            const longUrl = 'https://example.com/stats-test';
            const shortId = await shortener.shorten(longUrl);
            
            const stats = await shortener.getStats(shortId);
            
            expect(stats).toBeDefined();
            expect(stats?.original).toBe(longUrl);
            expect(stats?.clicks).toBe(0);
            expect(stats?.createdAt).toBeGreaterThan(0);
            expect(stats?.isCustom).toBe(false);
        });

        it('should return null for non-existent URL', async () => {
            const stats = await shortener.getStats('nonexistent123');
            expect(stats).toBeNull();
        });

        it('should track clicks in statistics', async () => {
            const longUrl = 'https://example.com/click-stats';
            const shortId = await shortener.shorten(longUrl);
            
            await shortener.trackClick(shortId);
            await shortener.trackClick(shortId);
            await shortener.trackClick(shortId);
            
            const stats = await shortener.getStats(shortId);
            expect(stats?.clicks).toBe(3);
        });
    });

    describe('delete', () => {
        it('should delete a short URL mapping', async () => {
            const longUrl = 'https://example.com/delete-test';
            const shortId = await shortener.shorten(longUrl);
            
            const deleted = await shortener.delete(shortId);
            expect(deleted).toBe(true);
            
            const original = await shortener.resolve(shortId);
            expect(original).toBeNull();
        });

        it('should return false for non-existent URL', async () => {
            const deleted = await shortener.delete('nonexistent123');
            expect(deleted).toBe(false);
        });
    });

    describe('exists', () => {
        it('should return true for existing short URL', async () => {
            const longUrl = 'https://example.com/exists-test';
            const shortId = await shortener.shorten(longUrl);
            
            const exists = await shortener.exists(shortId);
            expect(exists).toBe(true);
        });

        it('should return false for non-existent short URL', async () => {
            const exists = await shortener.exists('nonexistent123');
            expect(exists).toBe(false);
        });
    });
});

describe('run (convenience function)', () => {
    let client: Redis;
    let shortener: URLShortener;

    beforeAll(async () => {
        client = new Redis();
        shortener = new URLShortener(client as any);
        await shortener.initialize();
    });

    afterAll(async () => {
        await client.quit();
    });

    it('should generate short URL and stats', async () => {
        const longUrl = 'https://example.com/convenience';
        const result = await run(client as any, longUrl);
        
        expect(result.shortUrl).toContain('/s/');
        expect(result.stats.original).toBe(longUrl);
        expect(result.stats.clicks).toBe(0);
    });
});