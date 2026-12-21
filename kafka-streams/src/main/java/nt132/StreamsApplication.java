package nt132;

import java.net.InetSocketAddress;
import com.sun.net.httpserver.HttpServer;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import static nt132.InventoryTopology.*;

public final class StreamsApplication {
    static String env(String name) { return Objects.requireNonNull(System.getenv(name),name); }
    static int number(String name) { return Integer.parseInt(env(name)); }

    // After a rebalance wait for source and repartition offsets to catch up before arming timers.
    static boolean caughtUp(Admin admin,String app,InventoryTopology t) throws Exception {
        List<String> topics=List.of(t.inventory,t.view,app+"-inventory-by-product-repartition",
                                    app+"-stock-view-by-product-repartition");
        var lookup=new HashMap<TopicPartition,OffsetSpec>();
        for (var topic:admin.describeTopics(topics).allTopicNames().get(6,TimeUnit.SECONDS).values())
            for (var p:topic.partitions()) lookup.put(new TopicPartition(topic.name(),p.partition()),OffsetSpec.latest());
        var ends=admin.listOffsets(lookup).all().get(6,TimeUnit.SECONDS);
        var consumed=admin.listConsumerGroupOffsets(app).partitionsToOffsetAndMetadata().get(6,TimeUnit.SECONDS);
        for (var entry:ends.entrySet()) {
            long end=entry.getValue().offset();
            var offset=consumed.get(entry.getKey());
            if (end>0 && (offset==null || offset.offset()<end-1)) return false;
        }
        return !lookup.isEmpty();
    }

    public static void main(String[] args) throws Exception {
        String app=env("STREAMS_APPLICATION_ID"), boot=env("STREAMS_BOOTSTRAP_SERVERS");
        var topology=new InventoryTopology(env("CDC_TOPIC_PREFIX")+".public.products",
            env("STOCK_VIEW_CDC_TOPIC_PREFIX")+".public.stock_levels",env("TOPIC_CONSISTENCY"),
            env("TOPIC_DISCREPANCIES"),number("STREAMS_PARTITIONS"),number("DISCREPANCY_THRESHOLD_MS"),
            number("DISCREPANCY_CHECK_INTERVAL_MS"));
        var props=new Properties();
        props.put("application.id",app);
        props.put("bootstrap.servers",boot);
        props.put("state.dir",env("STREAMS_STATE_DIR"));
        props.put("num.stream.threads",env("STREAMS_NUM_THREADS"));
        props.put("replication.factor",env("STREAMS_REPLICATION_FACTOR"));
        props.put("topic.min.insync.replicas",env("STREAMS_MIN_ISR"));
        props.put("processing.guarantee",env("STREAMS_PROCESSING_GUARANTEE"));
        props.put("commit.interval.ms",env("STREAMS_COMMIT_INTERVAL_MS"));
        props.put("statestore.cache.max.bytes",0L);
        props.put("consumer.auto.offset.reset","earliest");
        props.put("consumer.isolation.level","read_committed");
        props.put("default.key.serde",Serdes.StringSerde.class);
        props.put("default.value.serde",Serdes.StringSerde.class);
        AtomicBoolean loaded=new AtomicBoolean();
        var streams=new KafkaStreams(topology.build(()->loaded.get() && snapshots.isEmpty()),props);
        streams.setStateListener((state,old)->{
            if (state!=KafkaStreams.State.RUNNING) loaded.set(false);
            System.out.println("Streams "+old+" -> "+state);
        });
        var admin=Admin.create(Map.of("bootstrap.servers",boot));
        var check=Executors.newSingleThreadScheduledExecutor();
        check.scheduleWithFixedDelay(()->{
            if (loaded.get() || streams.state()!=KafkaStreams.State.RUNNING) return;
            try {
                if (caughtUp(admin,app,topology) && snapshots.isEmpty() && streams.state()==KafkaStreams.State.RUNNING)
                    loaded.set(true);
            } catch (Exception e) {
                System.err.println("Waiting for committed offsets: "+e.getClass().getSimpleName());
            }
        },1,2,TimeUnit.SECONDS);
        // A KRaft metadata response can name a broker instead of the active controller.
        // Query the quorum itself, independently of stream processing and HTTP requests.
        var leader=new AtomicInteger(-1);
        var monitor=Executors.newSingleThreadScheduledExecutor();
        monitor.scheduleWithFixedDelay(()->{
            try {
                leader.set(admin.describeMetadataQuorum().quorumInfo().get(5,TimeUnit.SECONDS).leaderId());
            } catch (Exception ignored) {
                leader.set(-1);
            }
        },0,10,TimeUnit.SECONDS);
        var server=HttpServer.create(new InetSocketAddress(7070),0);
        server.createContext("/",exchange->{
            boolean ready=streams.state()==KafkaStreams.State.RUNNING && loaded.get() && snapshots.isEmpty();
            var body=JSON.createObjectNode().put("state",streams.state().name()).put("ready",ready)
                .put("application_id",app).put("threshold_ms",topology.threshold)
                .put("interval_ms",topology.interval).put("rejected",rejected.get())
                .put("guarantee",env("STREAMS_PROCESSING_GUARANTEE"));
            int current=leader.get();
            if (current>=0) body.put("controller",current);
            byte[] bytes=JSON.writeValueAsBytes(body);
            exchange.getResponseHeaders().set("Content-Type","application/json");
            exchange.sendResponseHeaders(!ready && exchange.getRequestURI().getPath().equals("/ready")?503:200,bytes.length);
            try (var out=exchange.getResponseBody()) { out.write(bytes); }
        });
        Runtime.getRuntime().addShutdownHook(new Thread(()->{
            monitor.shutdownNow();
            check.shutdownNow();
            server.stop(0);
            streams.close(Duration.ofSeconds(30));
            admin.close(Duration.ofSeconds(3));
        }));
        server.start();
        streams.start();
    }
}
