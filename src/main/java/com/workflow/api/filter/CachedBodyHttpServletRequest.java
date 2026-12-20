/** 模块说明：支持重复读取请求体的 ServletRequest 包装器，确保防抖读取 Body 后 Controller 仍可正常反序列化。 */
package com.workflow.api.filter;

import jakarta.servlet.ReadListener;
import jakarta.servlet.ServletInputStream;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletRequestWrapper;

import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.SequenceInputStream;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;

/**
 * 缓存最大 1MB 以内的 HTTP 请求体；超限请求保留完整流供后续处理并跳过防抖摘要计算。
 */
public class CachedBodyHttpServletRequest extends HttpServletRequestWrapper {
    public static final int MAX_CACHED_BYTES = 1024 * 1024;

    private final byte[] cachedBody;
    private final boolean bodyTooLarge;
    private final InputStream overflowRemainder;

    /** 方法说明：在构造时读取最多 1MB 请求体供防抖校验与下游重放使用。 */
    public CachedBodyHttpServletRequest(HttpServletRequest request) throws IOException {
        super(request);
        ServletInputStream rawStream = request.getInputStream();
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        byte[] chunk = new byte[4096];
        int total = 0;
        boolean exceeded = false;
        while (true) {
            int maxToRead = Math.min(chunk.length, (MAX_CACHED_BYTES + 1) - total);
            int read = rawStream.read(chunk, 0, maxToRead);
            if (read == -1) {
                break;
            }
            buffer.write(chunk, 0, read);
            total += read;
            if (total > MAX_CACHED_BYTES) {
                exceeded = true;
                break;
            }
        }
        this.cachedBody = buffer.toByteArray();
        this.bodyTooLarge = exceeded;
        this.overflowRemainder = exceeded ? rawStream : null;
    }

    /** 方法说明：返回缓存的请求体字节数组（当 isBodyTooLarge() 为 false 时代表完整请求体）。 */
    public byte[] getCachedBody() {
        return cachedBody;
    }

    /** 方法说明：判断请求体是否超过缓存阈值，超限请求应直接放行避免内存放大。 */
    public boolean isBodyTooLarge() {
        return bodyTooLarge;
    }

    @Override
    /** 方法说明：返回可安全重放的 ServletInputStream，保证下游 Spring MVC @RequestBody 正常解析。 */
    public ServletInputStream getInputStream() {
        InputStream backing = bodyTooLarge
                ? new SequenceInputStream(new ByteArrayInputStream(cachedBody), overflowRemainder)
                : new ByteArrayInputStream(cachedBody);
        return new CachedServletInputStream(backing);
    }

    @Override
    /** 方法说明：基于可重放输入流构造字符读取器。 */
    public BufferedReader getReader() {
        String encoding = getCharacterEncoding();
        Charset charset = (encoding == null || encoding.isBlank())
                ? StandardCharsets.UTF_8 : Charset.forName(encoding);
        return new BufferedReader(new InputStreamReader(getInputStream(), charset));
    }

    private static final class CachedServletInputStream extends ServletInputStream {
        private final InputStream delegate;
        private boolean finished;

        /** 方法说明：包装底层输入流以支持可重放读取。 */
        private CachedServletInputStream(InputStream delegate) {
            this.delegate = delegate;
        }

        /** 方法说明：返回输入流是否已读取完毕。 */
        @Override
        public boolean isFinished() {
            return finished;
        }

        /** 方法说明：同步可重放流始终可读。 */
        @Override
        public boolean isReady() {
            return true;
        }

        /** 方法说明：不支持异步读取监听器。 */
        @Override
        public void setReadListener(ReadListener readListener) {
            throw new UnsupportedOperationException("Async ReadListener is not supported");
        }

        /** 方法说明：读取单个字节，流结束时标记已完成。 */
        @Override
        public int read() throws IOException {
            int b = delegate.read();
            if (b == -1) {
                finished = true;
            }
            return b;
        }

        /** 方法说明：批量读取字节，流结束时标记已完成。 */
        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            int count = delegate.read(b, off, len);
            if (count == -1) {
                finished = true;
            }
            return count;
        }
    }
}
