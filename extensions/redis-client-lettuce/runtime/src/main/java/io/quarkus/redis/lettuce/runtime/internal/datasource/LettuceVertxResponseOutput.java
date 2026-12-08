package io.quarkus.redis.lettuce.runtime.internal.datasource;

import java.util.ArrayList;
import java.util.List;

import io.lettuce.core.codec.RedisCodec;
import io.lettuce.core.output.NestedMultiOutput;
import io.vertx.core.buffer.Buffer;
import io.vertx.redis.client.Response;
import io.vertx.redis.client.impl.types.BooleanType;
import io.vertx.redis.client.impl.types.BulkType;
import io.vertx.redis.client.impl.types.MultiType;
import io.vertx.redis.client.impl.types.NumberType;

final class LettuceVertxResponseOutput<K, V> extends NestedMultiOutput<K, V> {

    private boolean wasArray;

    LettuceVertxResponseOutput(RedisCodec<K, V> codec) {
        super(codec);
    }

    @Override
    public void multi(int count) {
        wasArray = true;
        super.multi(count);
    }

    @Override
    public void set(boolean value) {
        if (!wasArray) {
            output = new ArrayList<>();
        }
        output.add(value);
    }

    Response toVertxResponse() {
        List<Object> raw = get();
        if (raw == null) {
            return null;
        }
        if (!wasArray) {
            if (raw.isEmpty()) {
                return null;
            }
            return convert(raw.getFirst());
        }
        MultiType multi = MultiType.create(raw.size(), false);
        for (Object o : raw) {
            multi.add(convert(o));
        }
        return multi;
    }

    private static Response convert(Object o) {
        return switch (o) {
            case null -> null;
            case Number n -> NumberType.create(n);
            case Boolean b -> BooleanType.create(b);
            case String s -> BulkType.create(Buffer.buffer(s), false);
            case byte[] bytes -> BulkType.create(Buffer.buffer(bytes), false);
            case List<?> list -> {
                MultiType multi = MultiType.create(list.size(), false);
                for (Object item : list) {
                    multi.add(convert(item));
                }
                yield multi;
            }
            default -> throw new IllegalStateException("Unsupported Lettuce response element type: " + o.getClass());
        };
    }
}
