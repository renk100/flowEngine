/** 模块说明：流程引擎源码文件 WorkflowEngineApplication.java。 */
package com.workflow;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Dependency entrypoint: Spring Boot wires REST, MyBatis, Redis, and engine beans.
 */
@SpringBootApplication
public class WorkflowEngineApplication {

/** 方法说明：启动 Spring Boot 应用，加载流程引擎的 Web、持久化和运行时组件。 */
    public static void main(String[] args) {
        SpringApplication.run(WorkflowEngineApplication.class, args);
    }
}
