/** 模块说明：验证操作人身份解析的网关头优先级、防伪和本地兜底策略。 */
package com.workflow.api.security;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

class OperatorIdentityResolverTest {

    @Test
    /** 方法说明：网关头存在时优先于请求体，且在两者一致时不报错。 */
    void headerWinsOverMatchingBodyOperator() {
        OperatorIdentityResolver resolver = new OperatorIdentityResolver(false);
        assertEquals(88L, resolver.resolve(88L, 88L));
    }

    @Test
    /** 方法说明：默认严格模式拒绝缺失网关头时通过请求体自报非 0 操作人。 */
    void strictModeRejectsBodyOnlyOperator() {
        OperatorIdentityResolver resolver = new OperatorIdentityResolver(false);
        assertThrows(SecurityException.class, () -> resolver.resolve(null, 88L));
        assertEquals(0L, resolver.resolve(null, 0L));
        assertEquals(0L, resolver.resolve(null, null));
    }

    @Test
    /** 方法说明：网关头与请求体不一致时拒绝伪造。 */
    void rejectsMismatchedHeaderAndBody() {
        OperatorIdentityResolver resolver = new OperatorIdentityResolver(true);
        assertThrows(SecurityException.class, () -> resolver.resolve(88L, 99L));
    }

    @Test
    /** 方法说明：显式开启本地兜底后允许请求体操作人。 */
    void fallbackModeAllowsBodyOperator() {
        OperatorIdentityResolver resolver = new OperatorIdentityResolver(true);
        assertEquals(88L, resolver.resolve(null, 88L));
    }

    @Test
    /** 方法说明：缺失或空白网关头返回 null，非法数字转请求参数错误。 */
    void parsesHeaderStrictly() {
        OperatorIdentityResolver resolver = new OperatorIdentityResolver(false);
        assertNull(resolver.parseHeader(" "));
        assertNull(resolver.parseHeader(null));
        assertEquals(88L, resolver.parseHeader(" 88 "));
        assertThrows(IllegalArgumentException.class, () -> resolver.parseHeader("abc"));
    }
}
