/** 模块说明：验证 ExecutionToken 与持久化实体之间的确定性转换。 */
package com.workflow.runtime.model;

import com.workflow.persistence.entity.ExecutionTokenEntity;
import com.workflow.changeset.ChangeSet;
import com.workflow.changeset.ForkGroupChange;
import com.workflow.changeset.ForkGroupRemoval;
import tools.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class ExecutionTokenSerializationTest {

    @Test
    /** 方法说明：验证 ExecutionToken 可保留父子 Token、Scope、计数器和 LSN 信息。 */
    void mapsExecutionTokenToEntityAndBack() {
        ObjectMapper objectMapper = tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build();
        ExecutionToken token = new ExecutionToken(
                9001L,
                8001L,
                List.of(9002L, 9003L),
                "join",
                TokenState.JOINING,
                ScopeType.SUB_PROCESS,
                2,
                1,
                200L,
                3);

        ExecutionTokenEntity entity = ExecutionTokenEntity.fromToken(
                1001L,
                77L,
                token,
                objectMapper);
        ExecutionToken restored = entity.toToken(objectMapper);

        assertEquals(1001L, entity.getInstanceId());
        assertEquals(77L, entity.getLastAppliedLsn());
        assertEquals("[9002,9003]", entity.getChildTokenIdsJson());
        assertEquals(token, restored);
    }

    @Test
    /** 方法说明：验证旧 WAL 中的 scope 字段仍可反序列化为 scopeType。 */
    void readsLegacyScopeFieldFromOlderWalSnapshot() throws Exception {
        ObjectMapper objectMapper = tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build();
        ExecutionToken token = ExecutionToken.root(9001L, "start", 200L, 3);
        String legacyJson = objectMapper.writeValueAsString(token).replace("\"scopeType\"", "\"scope\"");

        ExecutionToken restored = objectMapper.readValue(legacyJson, ExecutionToken.class);

        assertEquals(token, restored);
    }

    @Test
    /** 方法说明：验证 Token 快照可随 ChangeSet 序列化进 WAL 并恢复。 */
    void serializesTokenSnapshotsInsideChangeSet() throws Exception {
        ObjectMapper objectMapper = tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build();
        ChangeSet changeSet = new ChangeSet();
        changeSet.setInstanceId(1001L);
        ExecutionToken token = ExecutionToken.root(9001L, "start", 200L, 3);
        changeSet.addTokenSnapshot(token);

        ChangeSet restored = objectMapper.readValue(objectMapper.writeValueAsBytes(changeSet), ChangeSet.class);

        assertEquals(List.of(token), restored.getTokenSnapshots());
    }

    @Test
    /** 方法说明：验证 fork 组配额变更与收敛删除可随 ChangeSet 序列化进 WAL 并恢复。 */
    void serializesForkGroupMutationsInsideChangeSet() throws Exception {
        ObjectMapper objectMapper = tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build();
        ChangeSet changeSet = new ChangeSet();
        changeSet.setInstanceId(1001L);
        ForkGroupChange change = new ForkGroupChange(1001L, 9001L, 3, 1);
        ForkGroupRemoval removal = new ForkGroupRemoval(1001L, 9002L);
        changeSet.addForkGroupChange(change);
        changeSet.addForkGroupRemoval(removal);

        ChangeSet restored = objectMapper.readValue(objectMapper.writeValueAsBytes(changeSet), ChangeSet.class);

        assertEquals(List.of(change), restored.getForkGroupChanges());
        assertEquals(List.of(removal), restored.getForkGroupRemovals());
    }
}
