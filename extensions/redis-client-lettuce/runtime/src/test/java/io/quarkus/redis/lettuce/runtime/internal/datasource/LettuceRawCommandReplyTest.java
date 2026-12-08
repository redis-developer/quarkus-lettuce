package io.quarkus.redis.lettuce.runtime.internal.datasource;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.quarkus.redis.datasource.RedisDataSource;
import io.quarkus.redis.datasource.transactions.TransactionResult;
import io.quarkus.redis.lettuce.runtime.internal.CommandsTestBase;
import io.vertx.redis.client.Response;
import io.vertx.redis.client.ResponseType;

class LettuceRawCommandReplyTest extends CommandsTestBase {

    private static final String RESP3 = "redis.setresp(3); ";

    RedisDataSource ds;

    @BeforeEach
    void initialize() {
        ds = blockingDataSource();
    }

    @Test
    void booleanReply() {
        Response reply = ds.execute("EVAL", RESP3 + "return true", "0");

        assertThat(reply.type()).isEqualTo(ResponseType.BOOLEAN);
        assertThat(reply.toBoolean()).isTrue();
    }

    @Test
    void falseIsABooleanNotNull() {
        Response reply = ds.execute("EVAL", RESP3 + "return false", "0");

        assertThat(reply).isNotNull();
        assertThat(reply.type()).isEqualTo(ResponseType.BOOLEAN);
        assertThat(reply.toBoolean()).isFalse();
    }

    @Test
    void booleansNestedInAnArray() {
        Response reply = ds.execute("EVAL", RESP3 + "return {true, false, 1}", "0");

        assertThat(reply.type()).isEqualTo(ResponseType.MULTI);
        assertThat(reply.size()).isEqualTo(3);
        assertThat(reply.get(0).toBoolean()).isTrue();
        assertThat(reply.get(1).toBoolean()).isFalse();
        assertThat(reply.get(2).toLong()).isEqualTo(1L);
    }

    @Test
    void booleanReplyInsideATransaction() {
        TransactionResult result = ds.withTransaction(tx -> {
            tx.execute("EVAL", RESP3 + "return true", "0");
            tx.execute("EVAL", RESP3 + "return {false, true}", "0");
        });

        assertThat(result.discarded()).isFalse();
        assertThat(result.hasErrors()).isFalse();
        assertThat(result.size()).isEqualTo(2);
        Response scalar = result.get(0);
        assertThat(scalar.type()).isEqualTo(ResponseType.BOOLEAN);
        assertThat(scalar.toBoolean()).isTrue();
        Response array = result.get(1);
        assertThat(array.size()).isEqualTo(2);
        assertThat(array.get(0).toBoolean()).isFalse();
        assertThat(array.get(1).toBoolean()).isTrue();
    }

}
