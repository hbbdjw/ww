package com.ww.runtime.server.security;

/**
 * 认证后端（会话/权限缓存）暂时不可用：与「会话不存在」严格区分。
 *
 * <p>会话存储走集群 CACHE（RF=1，属主单点）。当属主不可达、gRPC 被取消或超时时，
 * 读路径会收到 {@link com.ww.runtime.common.RuntimeFrameworkException} 等传输层异常。
 * 这类失败不代表用户未登录——把它折叠成 401 会让客户端误以为登录失效而跳登录页、
 * 反复重登（而重登又依赖同一个不可用的缓存）。因此这里显式抛出本异常，
 * 由鉴权过滤器映射为 <b>503</b>（可重试），与「token 无效/过期」的 401 分离。</p>
 */
public class AuthBackendUnavailableException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    public AuthBackendUnavailableException(String message, Throwable cause) {
        super(message, cause);
    }
}
