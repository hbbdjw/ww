package com.ww.runtime.monitor;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

/**
 * /proc 伪文件读取工具：单次读全量小文件（KB 级），失败/不存在返回 null——
 * 采集器据此把指标降级为不可用，绝不抛穿采样循环。跨平台语义即"文件在就采，
 * 不在就缺"，无需显式 OS 判定。
 */
final class ProcFiles {

    private ProcFiles() {
    }

    /** 读取整个 /proc 文件为行列表；不可读（不存在/权限/IO 错误）返回 null。 */
    static List<String> readLines(String path) {
        try {
            return Files.readAllLines(Path.of(path), StandardCharsets.UTF_8);
        } catch (IOException | RuntimeException e) {
            return null;
        }
    }
}
