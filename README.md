# codex-skill-production-kit

一个纯 Python 标准库的本地实战包，用一条可运行流程组合：

- 稳定幂等键与参数散列；
- 资源租约、所有者令牌与 fencing number；
- 错误分类、有限重试和指数退避；
- closed/open/half-open 熔断状态；
- 唯一副作用与结果验证；
- SHA-256 前向哈希审计链。

它不会访问真实公众号、GitHub 或任何外部账号。

## 快速运行

```bash
cd production-skill
python3 scripts/production_skill.py run \
  --key job-1001 \
  --resource draft:42 \
  --payload '{"title":"demo"}' \
  --sequence 503,503,200
```

再次运行同一命令，会返回 `replayed`，且 `effects` 表仍只有一条记录。

查看本地证据：

```bash
python3 scripts/production_skill.py inspect
cat demo/audit.jsonl
```

## 自动测试

在资料包根目录运行：

```bash
python3 -m unittest discover -s tests -v
```

测试覆盖重试恢复、幂等重放、参数冲突、锁忙、过期接管、永久错误、熔断快速失败和审计链连续性。

## 安全边界

这是本地教学实现，不替代真实平台的服务端幂等、分布式锁、限流器、远端结果查询或凭证系统。接入真实外部写操作时，必须继续保留人工确认和远端验证。
