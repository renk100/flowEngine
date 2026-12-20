/** 模块说明：实现应用启动时从 DB 加载流程定义并注册至内存注册中心。 */
package com.workflow.definition.service;

import com.workflow.definition.compiler.JsonDefinitionCompiler;
import com.workflow.definition.model.CompiledDefinition;
import com.workflow.definition.registry.ProcessDefinitionRegistry;
import com.workflow.definition.repository.ProcessDefinitionRepository;
import com.workflow.persistence.entity.ProcessDefinitionEntity;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * 应用启动引导器：从 DB 加载全部已部署的流程定义，重新编译并注册至内存 Registry。
 *
 * 依赖说明：
 * - repository 读取 DB 中持久化的原始 JSON 定义。
 * - compiler 将 JSON 编译为不可变 CompiledDefinition。
 * - registry 将编译制品注册到内存，供 Workflow Kernel 运行时查表。
 * - 服务重启后内存 registry 清空，通过此引导器自动恢复。
 */
@Component
public class ProcessDefinitionBootstrap implements ApplicationRunner {
    private static final Logger log = LoggerFactory.getLogger(ProcessDefinitionBootstrap.class);

    private final ProcessDefinitionRepository repository;
    private final ProcessDefinitionRegistry registry;
    private final JsonDefinitionCompiler compiler;
    private final ObjectMapper objectMapper = tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build();

    /** 方法说明：注入仓库、注册中心和编译器，创建启动引导器。 */
    public ProcessDefinitionBootstrap(
            ProcessDefinitionRepository repository,
            ProcessDefinitionRegistry registry,
            JsonDefinitionCompiler compiler) {
        this.repository = repository;
        this.registry = registry;
        this.compiler = compiler;
    }

    /** 方法说明：应用启动后从 DB 加载全部流程定义，编译并注册至内存 Registry。 */
    @Override
    public void run(ApplicationArguments args) {
        List<ProcessDefinitionEntity> allDefinitions = repository.findAll();
        if (allDefinitions.isEmpty()) {
            log.info("启动引导：DB 中无流程定义，跳过注册");
            return;
        }

        long startedAt = System.currentTimeMillis();
        log.debug("启动引导：开始从 DB 加载流程定义 count={}", allDefinitions.size());
        int success = 0;
        int failed = 0;

        for (ProcessDefinitionEntity entity : allDefinitions) {
            try {
                // 兼容历史 DSL 中缺失或错误的身份字段，始终以数据库主键和版本注册。
                CompiledDefinition compiled = compiler.compileArtifacts(normalizeIdentity(entity));
                registry.register(compiled);
                success++;
                log.debug("启动引导：注册成功 keyName={} version={} startNode={} nodeCount={}",
                        entity.getKeyName(), entity.getVersion(),
                        compiled.startNodeKey(), compiled.graph().nodes().size());
            } catch (Exception error) {
                // 单个历史定义编译或注册失败不影响其他定义，记录错误后继续加载
                failed++;
                log.error("启动引导：注册失败 keyName={} version={} error={}",
                        entity.getKeyName(), entity.getVersion(), error.getMessage(), error);
            }
        }

        log.info("启动引导：流程定义预加载完成 success={} failed={} total={} elapsedMs={}",
                success, failed, allDefinitions.size(), System.currentTimeMillis() - startedAt);
    }

    /** 方法说明：启动恢复时把流程定义身份绑定到数据库实体，保证重启后可按 DB ID 查找。 */
    private String normalizeIdentity(ProcessDefinitionEntity entity) {
        try {
            ObjectNode root = (ObjectNode) objectMapper.readTree(entity.getDefinitionJson());
            root.put("processDefId", entity.getId());
            root.put("version", entity.getVersion());
            return objectMapper.writeValueAsString(root);
        } catch (Exception error) {
            throw new IllegalArgumentException("definitionJson must be a JSON object", error);
        }
    }
}
