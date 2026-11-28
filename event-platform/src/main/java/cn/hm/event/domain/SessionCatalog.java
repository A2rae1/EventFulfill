package cn.hm.event.domain;

import cn.hm.event.domain.Rows.Session;
import cn.hm.event.persistence.EventMapper;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.*;
import org.redisson.api.RedissonClient;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

/** Cache Aside for display only. Database allocation remains authoritative even during cache outage/staleness. */
@Service
public class SessionCatalog {
    private final EventMapper db; private final StringRedisTemplate redis; private final ObjectMapper json;
    private final ObjectProvider<RedissonClient> locks; private final boolean enabled;
    private record Entry(Session value,long expires) {}
    private final ConcurrentHashMap<String,CompletableFuture<Session>> loads=new ConcurrentHashMap<>();
    private final Semaphore fallbackSlots=new Semaphore(4);
    private final Map<String,Entry> fallbackCache=new LinkedHashMap<>();
    private volatile long redisFailedUntil;
    public SessionCatalog(EventMapper db,StringRedisTemplate redis,ObjectMapper json,ObjectProvider<RedissonClient> locks,@Value("${app.redis-enabled:true}") boolean enabled) {
        this.db=db;this.redis=redis;this.json=json;this.locks=locks;this.enabled=enabled;
    }
    public Session get(String id) {
        if(!enabled) return load(id);
        if(System.nanoTime()<redisFailedUntil)return fallback(id);
        String key="session:display:"+id;
        try {
            String cached=redis.opsForValue().get(key);
            if(cached!=null) return parse(cached);
            var client=locks.getIfAvailable();
            if(client==null) return fallback(id);
            var lock=client.getLock("cache-rebuild:"+id);
            if(!lock.tryLock(50,TimeUnit.MILLISECONDS)) throw new DomainException(503,"CACHE_REBUILDING","页面正在更新，请重试");
            try {
                cached=redis.opsForValue().get(key); if(cached!=null) return parse(cached);
                Session s=db.session(id);
                if(s==null||!s.published()) { redis.opsForValue().set(key,"NULL",Duration.ofSeconds(5)); throw DomainException.missing(); }
                redis.opsForValue().set(key,json.writeValueAsString(s),Duration.ofSeconds(10+ThreadLocalRandom.current().nextInt(10)));
                return s;
            } finally { if(lock.isHeldByCurrentThread()) lock.unlock(); }
        } catch(DomainException e) {throw e;}
        catch(InterruptedException e) {Thread.currentThread().interrupt();throw new DomainException(503,"INTERRUPTED","请求被中断");}
        catch(Exception e) {
            redisFailedUntil=System.nanoTime()+TimeUnit.SECONDS.toNanos(1);
            return fallback(id);
        }
    }
    private Session cachedFallback(String id) {
        synchronized(fallbackCache) {
            Entry entry=fallbackCache.get(id);
            if(entry==null)return null;
            if(entry.expires()<System.nanoTime()){fallbackCache.remove(id);return null;}
            return entry.value();
        }
    }
    private Session fallback(String id) {
        Session cached=cachedFallback(id);
        if(cached!=null)return cached;
        var created=new CompletableFuture<Session>();
        var existing=loads.putIfAbsent(id,created);
        if(existing!=null) {
            try {return existing.get(800,TimeUnit.MILLISECONDS);}
            catch(InterruptedException error){Thread.currentThread().interrupt();throw unavailable("INTERRUPTED");}
            catch(ExecutionException error){if(error.getCause() instanceof DomainException domain)throw domain;throw unavailable("READ_UNAVAILABLE");}
            catch(TimeoutException error){throw unavailable("READ_BUSY");}
        }
        boolean acquired=false;
        try {
            acquired=fallbackSlots.tryAcquire();
            if(!acquired)throw unavailable("READ_BUSY");
            cached=cachedFallback(id);
            Session value=cached!=null?cached:load(id);
            synchronized(fallbackCache) {
                fallbackCache.put(id,new Entry(value,System.nanoTime()+TimeUnit.SECONDS.toNanos(1)));
                while(fallbackCache.size()>512)fallbackCache.remove(fallbackCache.keySet().iterator().next());
            }
            created.complete(value);return value;
        } catch(RuntimeException error){created.completeExceptionally(error);throw error;}
        finally {if(acquired)fallbackSlots.release();loads.remove(id,created);}
    }
    private DomainException unavailable(String code){return new DomainException(503,code,"页面暂时繁忙，请稍后重试");}
    private Session parse(String s) throws Exception { if(s.equals("NULL")) throw DomainException.missing();return json.readValue(s,Session.class); }
    private Session load(String id) {Session s=db.session(id);if(s==null||!s.published())throw DomainException.missing();return s;}
}
