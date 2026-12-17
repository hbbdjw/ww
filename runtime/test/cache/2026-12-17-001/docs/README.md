# QA Documentation - ww-runtime-cache

**Status**: 🟡 首轮功能/稳定性/集群场景测试已完成（存在 5 个 P1 缺陷待修复回归）
**Executed**: 2026-12-17
**Framework**: Google Testing Standards (AAA) + qa-testing-cn

---

## 📌 结果速览

| 套件 | 用例 | 通过 | 失败 | 通过率 |
| --- | --- | --- | --- | --- |
| 功能（`cache_functional_suite.py`） | 114 | 102 | 12 | 89.47% |
| 稳定性/并发（`cache_stability_suite.py`） | 12 | 11 | 1 | 91.67% |
| 集群场景（`cache_cluster_scenarios.py`） | 5 | 3 | 2 | 60.00% |
| **合计** | **131** | **116** | **15** | **88.55%** |

缺陷 16 个：P1=5（BUG-001/002/006/007/013）、P2=4（BUG-003/004/005/015）、P3=7（BUG-008/009/010/011/012/014/016）、P0=0。

---

## 📚 Document Index

### 测试文档
- `01-CACHE-测试用例.md` - 功能用例（114 条，由 `cache_functional_suite.py` 元数据自动生成）
- `02-CACHE-缺陷报告.md` - 缺陷详情（16 个，与 `BUG-TRACKING.csv` 同源）
- `03-CACHE-功能测试报告.md` - 测试报告（范围/环境/结果/门禁/风险/后续建议）
- `04-CACHE-稳定性与集群场景用例.md` - 稳定性与集群场景用例（自动生成）

### 台账
- `BUG-TRACKING.csv` - 缺陷台账（16 条）
- `TEST-EXECUTION-TRACKING.csv` - 执行追踪（131 条，含证据摘要）

### 套件与脚本（`../e2e/`）
- `cache_functional_suite.py` - 功能套件（`--only` 跑单条、`--render-doc` 渲染用例文档）
- `cache_stability_suite.py` - 稳定性/并发套件（`--soak-seconds` 控制压测时长）
- `cache_cluster_scenarios.py` - 集群多场景套件（`--destructive` 启用宕机/退役恢复场景）
- `report_tools.py` - 重新生成缺陷/执行台账与场景用例文档

### 结果
- `../results/functional-result.json`、`stability-result.json`、`cluster-scenarios-result.json`

---

## 🎯 Quality Gates

| Gate | Target | Status |
|------|--------|--------|
| Pass Rate | ≥80% | ✅ 88.55% |
| P0 Bugs | 0 | ✅ 0 |
| P0 用例全部通过 | 100% | ❌ TC-X-015（BUG-002） |
| P1 Bugs | 0 | ❌ 5 个待修复 |
| 稳定性压测错误率 | 0 | ✅ 0 错误（15s / 9508 ops / QPS≈633 / p95≈25ms）|

**结论**：未达发布标准，需修复 P1 缺陷与 BUG-015 后回归。

---

## 🚀 复现命令

```bash
python test/cache/2026-12-17-001/e2e/cache_functional_suite.py --output test/cache/2026-12-17-001/results/functional-result.json
python test/cache/2026-12-17-001/e2e/cache_stability_suite.py --soak-seconds 15 --output test/cache/2026-12-17-001/results/stability-result.json
python test/cache/2026-12-17-001/e2e/cache_cluster_scenarios.py --destructive --output test/cache/2026-12-17-001/results/cluster-scenarios-result.json
python test/cache/2026-12-17-001/e2e/report_tools.py
```

### 环境注意
- 8091 为 LB 入口，`/cache/**` 请求会被轮询代理到各 ACTIVE 节点（含本机）；`/cache/scan` 为节点本地视图，取 node-1 本机视图需携带 `X-RT-LB-Forwarded: 1` 防环头。8092-8094 直连各节点本机。
- `--destructive` 会通过 Docker API（127.0.0.1:2375）停止/启动并退役/重新纳管 node-4，套件内自动恢复；执行后请确认 `/rt/nodes` 4 节点 ACTIVE、分布恢复 1035/1035/1030/996、`qa:*` 数据清理。
- BUG-014 验证会在控制面留下幽灵能力记录（node-9 / node-does-not-exist），不影响数据面，需研发修复后清理。
