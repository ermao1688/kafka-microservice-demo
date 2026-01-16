package com.example.price.controller;

import org.springframework.cache.CacheManager;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.web.bind.annotation.*;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

@RestController
@RequestMapping("/cache")
public class CacheController {
    
    private final CacheManager cacheManager;
    private final RedisTemplate<String, Object> redisTemplate;
    
    public CacheController(CacheManager cacheManager, RedisTemplate<String, Object> redisTemplate) {
        this.cacheManager = cacheManager;
        this.redisTemplate = redisTemplate;
    }
    
    @GetMapping("/stats")
    public Map<String, Object> getCacheStats() {
        Map<String, Object> stats = new HashMap<>();
        stats.put("cacheNames", cacheManager.getCacheNames());
        
        cacheManager.getCacheNames().forEach(cacheName -> {
            var cache = cacheManager.getCache(cacheName);
            if (cache != null) {
                stats.put(cacheName + "_status", "active");
            }
        });
        
        // Add Redis connection info
        try {
            redisTemplate.getConnectionFactory().getConnection().ping();
            stats.put("redis_status", "connected");
        } catch (Exception e) {
            stats.put("redis_status", "disconnected");
            stats.put("redis_error", e.getMessage());
        }
        
        return stats;
    }
    
    @DeleteMapping("/clear/{cacheName}")
    public Map<String, String> clearCache(@PathVariable String cacheName) {
        var cache = cacheManager.getCache(cacheName);
        if (cache != null) {
            cache.clear();
            return Map.of(
                "status", "cleared", 
                "cache", cacheName,
                "timestamp", String.valueOf(System.currentTimeMillis())
            );
        }
        return Map.of(
            "status", "not_found", 
            "cache", cacheName
        );
    }
    
    @DeleteMapping("/clear")
    public Map<String, String> clearAllCaches() {
        int count = 0;
        for (String cacheName : cacheManager.getCacheNames()) {
            var cache = cacheManager.getCache(cacheName);
            if (cache != null) {
                cache.clear();
                count++;
            }
        }
        return Map.of(
            "status", "all_caches_cleared",
            "count", String.valueOf(count),
            "timestamp", String.valueOf(System.currentTimeMillis())
        );
    }
    
    @GetMapping("/keys/{pattern}")
    public Map<String, Object> getKeysByPattern(@PathVariable String pattern) {
        Map<String, Object> result = new HashMap<>();
        try {
            var keys = redisTemplate.keys(pattern);
            result.put("pattern", pattern);
            result.put("count", keys != null ? keys.size() : 0);
            result.put("keys", keys);
        } catch (Exception e) {
            result.put("error", e.getMessage());
        }
        return result;
    }
}

