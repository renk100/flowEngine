/** 模块说明：验证应用启动时从 DB 加载流程定义并注册至内存 Registry 的行为。 */
package com.workflow.definition.service;

import com.workflow.TestDoubles;
import com.workflow.definition.compiler.JsonDefinitionCompiler;
import com.workflow.definition.registry.InMemoryProcessDefinitionRegistry;
import com.workflow.definition.registry.ProcessDefinitionRegistry;
import com.workflow.definition.repository.ProcessDefinitionRepository;
import com.workflow.persistence.entity.ProcessDefinitionEntity;
import org.junit.jupiter.api.Test;
import org.springframework.boot.DefaultApplicationArguments;

import java.time.LocalDateTime;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ProcessDefinitionBootstrapTest {

    @Test
    /** 方法说明：验证启动时从 DB 加载已部署定义，编译并注册到内存 Registry。 */
    void loadsDefinitionsFromDbAndRegistersToRegistryOnStartup() {
        ProcessDefinitionRepository repository = TestDoubles.processDefinitionRepository();
        ProcessDefinitionRegistry registry = new InMemoryProcessDefinitionRegistry();
        JsonDefinitionCompiler compiler = new JsonDefinitionCompiler();

        String json = """
                {
                  "processDefId": 100,
                  "version": 1,
                  "startNodeKey": "start",
                  "nodes": [
                    {"key":"start","type":"START","edges":[{"target":"end"}]},
                    {"key":"end","type":"END","edges":[]}
                  ]
                }
                """;

        ProcessDefinitionEntity entity = new ProcessDefinitionEntity(
                1L, "leave-flow", "请假流程", 1, json, 1, LocalDateTime.now(), LocalDateTime.now());
        repository.save(entity);

        ProcessDefinitionBootstrap bootstrap = new ProcessDefinitionBootstrap(repository, registry, compiler);
        bootstrap.run(new DefaultApplicationArguments());

        assertTrue(registry.find(1L, 1).isPresent());
        assertEquals("start", registry.getStartNodeKey(1L, 1));
    }

    @Test
    /** 方法说明：启动引导只预加载启用定义；停用版本由注册中心缓存兜底加载器按需编译，避免无效历史停用定义阻断启动。 */
    void bootstrapSkipsDisabledDefinitionsForLazyFallbackLoading() {
        ProcessDefinitionRepository repository = TestDoubles.processDefinitionRepository();
        ProcessDefinitionRegistry registry = new InMemoryProcessDefinitionRegistry();
        JsonDefinitionCompiler compiler = new JsonDefinitionCompiler();
        String json = """
                {"processDefId":300,"version":1,"startNodeKey":"start",
                 "nodes":[{"key":"start","type":"START","edges":[{"target":"end"}]},
                  {"key":"end","type":"END","edges":[]}]}
                """;
        repository.save(new ProcessDefinitionEntity(
                3L, "disabled-flow", "停用流程", 1, json, 0, LocalDateTime.now(), LocalDateTime.now()));

        new ProcessDefinitionBootstrap(repository, registry, compiler)
                .run(new DefaultApplicationArguments());

        assertTrue(registry.find(3L, 1).isEmpty());
    }

    @Test
    /** 方法说明：验证 DB 为空时启动引导跳过注册且不抛异常。 */
    void skipsRegistrationWhenDbIsEmpty() {
        ProcessDefinitionRepository repository = TestDoubles.processDefinitionRepository();
        ProcessDefinitionRegistry registry = new InMemoryProcessDefinitionRegistry();
        JsonDefinitionCompiler compiler = new JsonDefinitionCompiler();

        ProcessDefinitionBootstrap bootstrap = new ProcessDefinitionBootstrap(repository, registry, compiler);
        bootstrap.run(new DefaultApplicationArguments());

        assertTrue(repository.findAll().isEmpty());
    }

    @Test
    /** 方法说明：验证单条定义编译失败时不阻塞其余定义的注册。 */
    void continuesOnSingleDefinitionFailure() {
        ProcessDefinitionRepository repository = TestDoubles.processDefinitionRepository();
        ProcessDefinitionRegistry registry = new InMemoryProcessDefinitionRegistry();
        JsonDefinitionCompiler compiler = new JsonDefinitionCompiler();

        String badJson = "{\"invalid\":true}";
        String goodJson = """
                {
                  "processDefId": 200,
                  "version": 1,
                  "startNodeKey": "start",
                  "nodes": [
                    {"key":"start","type":"START","edges":[{"target":"end"}]},
                    {"key":"end","type":"END","edges":[]}
                  ]
                }
                """;

        repository.save(new ProcessDefinitionEntity(
                1L, "bad-flow", "坏流程", 1, badJson, 1, LocalDateTime.now(), LocalDateTime.now()));
        repository.save(new ProcessDefinitionEntity(
                2L, "good-flow", "好流程", 1, goodJson, 1, LocalDateTime.now(), LocalDateTime.now()));

        ProcessDefinitionBootstrap bootstrap = new ProcessDefinitionBootstrap(repository, registry, compiler);
        bootstrap.run(new DefaultApplicationArguments());

        assertTrue(registry.find(2L, 1).isPresent());
        assertTrue(registry.find(1L, 1).isEmpty());
    }
}
