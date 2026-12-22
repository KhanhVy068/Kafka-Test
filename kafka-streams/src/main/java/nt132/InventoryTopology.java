package nt132;

import com.fasterxml.jackson.databind.*;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.*;
import org.apache.kafka.streams.kstream.*;
import org.apache.kafka.streams.state.*;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;

public final class InventoryTopology {
    static final ObjectMapper JSON = new ObjectMapper();
    static final AtomicLong rejected = new AtomicLong();
    static final Set<String> snapshots = ConcurrentHashMap.newKeySet();
    static final String STORE = "discrepancy", DUE = "pending";
    final String inventory, view, consistency, alerts;
    final int partitions;
    final long threshold, interval;

    InventoryTopology(String inventory, String view, String consistency, String alerts,
                      int partitions, long threshold, long interval) {
        this.inventory=inventory;
        this.view=view;
        this.consistency=consistency;
        this.alerts=alerts;
        this.partitions=partitions;
        this.threshold=threshold;
        this.interval=interval;
        if (threshold<=0 || interval<=0 || partitions<=0) throw new IllegalArgumentException();
    }

    static ObjectNode parse(String text) {
        try { return (ObjectNode)JSON.readTree(text); }
        catch (Exception e) { throw new IllegalArgumentException("Invalid JSON"); }
    }

    static long number(JsonNode value) {
        if (!value.isIntegralNumber() || !value.canConvertToLong() || value.longValue()<0)
            throw new IllegalArgumentException("Invalid stock or version");
        return value.longValue();
    }

    static KeyValue<String,String> normalize(String source, String key, String value) {
        var event=value==null?JSON.createObjectNode():parse(value);
        var op=value==null?"d":event.path("op").asText();
        if (!Set.of("r","c","u","d").contains(op)) throw new IllegalArgumentException("Unknown operation");
        var body=event.path(op.equals("d")?"before":"after");
        var id=key==null?body.path("product_id"):parse(key).path("product_id");
        if (!id.isTextual() || id.asText().isBlank() || id.asText().length()>50 ||
            (body.has("product_id") && !id.equals(body.get("product_id"))))
            throw new IllegalArgumentException("Invalid product key");
        var state=JSON.createObjectNode().put("product_id",id.asText()).put("source",source)
                 .put("deleted",op.equals("d"));
        var meta=event.path("source");
        state.set("source_timestamp",meta.get("ts_ms"));
        state.set("lsn",meta.get("lsn"));
        if (!op.equals("d")) {
            if (!body.has("product_id")) throw new IllegalArgumentException("Missing product_id");
            state.put("stock",Math.toIntExact(number(body.path(source.equals("inventory")?"stock":"stock_after"))));
            state.put("version",number(body.path("version")));
        }
        return KeyValue.pair(id.asText(),state.toString());
    }

    static String newest(String old, String next) {
        var a=parse(old);
        var b=parse(next);
        if (a.path("lsn").isNumber() && b.path("lsn").isNumber() && b.get("lsn").asLong()<a.get("lsn").asLong()) {
            rejected.incrementAndGet();
            return old;
        }
        if (!a.path("deleted").asBoolean() && !b.path("deleted").asBoolean()) {
            if (a.get("version").asLong()>b.get("version").asLong()) {
                rejected.incrementAndGet();
                return old;
            }
            if (a.get("version").equals(b.get("version")) && !a.get("stock").equals(b.get("stock")))
                System.err.println("Same version stock conflict in "+b.path("source"));
        }
        return next;
    }

    KTable<String,String> table(StreamsBuilder builder, String topic, String source) {
        String topicName=source.equals("stock-view")?"stock":source;
        var string=Serdes.String();
        KStream<String,String> raw=builder.stream(topic,Consumed.with(string,string));
        KStream<String,String> normalized=raw.map((key,value)->{
            try {
                if (value!=null) {
                    String stage=parse(value).path("source").path("snapshot").asText();
                    if ("true".equals(stage) || "first".equals(stage)) snapshots.add(source);
                    if ("last".equals(stage) || "false".equals(stage)) snapshots.remove(source);
                }
                return normalize(source,key,value);
            } catch (RuntimeException ex) {
                rejected.incrementAndGet();
                System.err.println("Rejected CDC "+topic+" "+ex.getClass().getSimpleName());
                return KeyValue.pair(null,null);
            }
        });
        return normalized.filter((key,value)->key!=null)
            .repartition(Repartitioned.<String,String>as(topicName)
                .withKeySerde(string).withValueSerde(string).withNumberOfPartitions(partitions))
            .groupByKey(Grouped.with(string,string))
            .reduce(InventoryTopology::newest,Materialized.<String,String,KeyValueStore<org.apache.kafka.common.utils.Bytes,byte[]>>
                as(topicName).withKeySerde(string).withValueSerde(string).withCachingDisabled())
            .mapValues(v->v==null || parse(v).path("deleted").asBoolean()?null:v);
    }

    static String compare(String left,String right) {
        var a=left==null?null:parse(left);
        var b=right==null?null:parse(right);
        var result=JSON.createObjectNode().put("inventory_present",a!=null).put("stock_view_present",b!=null);
        result.set("product_id",(a!=null?a:b).get("product_id"));
        for (String field:new String[]{"stock","version","source_timestamp"}) {
            result.set("inventory_"+field,a==null?null:a.get(field));
            result.set("stock_view_"+field,b==null?null:b.get(field));
        }
        String type;
        if (a==null || b==null) {
            type=a==null?"MISSING_INVENTORY":"MISSING_STOCK_VIEW";
            result.putNull("difference").putNull("absolute_difference").putNull("version_difference");
        } else {
            long diff=a.get("stock").asLong()-b.get("stock").asLong();
            long version=a.get("version").asLong()-b.get("version").asLong();
            result.put("difference",diff).put("absolute_difference",Math.abs(diff)).put("version_difference",version);
            type=diff==0 ? (version==0?"CONSISTENT":"VERSION_MISMATCH")
                        : (version==0?"SAME_VERSION_DIFFERENT_STOCK":"STOCK_AND_VERSION_MISMATCH");
            if (diff!=0) result.put("stock_mismatch","STOCK_MISMATCH");
        }
        return result.put("mismatch_type",type).toString();
    }

    Topology build(BooleanSupplier ready) {
        var builder=new StreamsBuilder();
        var string=Serdes.String();
        for (String name:new String[]{STORE,DUE})
            builder.addStateStore(Stores.keyValueStoreBuilder(Stores.persistentKeyValueStore(name),string,string));
        KStream<String,String> output=table(builder,inventory,"inventory")
            .outerJoin(table(builder,view,"stock-view"),InventoryTopology::compare)
            .toStream().process(()->new DiscrepancyProcessor(threshold,interval,ready), STORE,DUE);
        var produced=Produced.with(string,string);
        output.filter((k,v)->v==null || !parse(v).has("event_type")).to(consistency,produced);
        output.filter((k,v)->v!=null && parse(v).has("event_type")).to(alerts,produced);
        return builder.build();
    }
}
