# duckport-binance-long-short-ratio

duckport-rs 插件：采集币安 U 本位 USDT 永续的三种多空比，5 分钟一个点，写入
`data.usdt_perp_long_short_ratio_5m`。

| 列 | 含义 | REST 接口 | 归档列 |
|---|---|---|---|
| `open_time` | 快照时刻（UTC，5 分钟对齐） | `timestamp` | `create_time` |
| `symbol` | 合约名 | | |
| `top_account_long_short_ratio` | 大户账户数多空比 | `topLongShortAccountRatio` | `count_toptrader_long_short_ratio` |
| `global_account_long_short_ratio` | 多空持仓人数比 | `globalLongShortAccountRatio` | `count_long_short_ratio` |
| `top_position_long_short_ratio` | 大户持仓量多空比 | `topLongShortPositionRatio` | `sum_toptrader_long_short_ratio` |

表没有主键，按 `(open_time, symbol)` 去重写入（staging + ANTI JOIN），在 `data.table_specs` 登记。

## 安装

```bash
duckport install binance-long-short-ratio --proxy http://localhost:1082
duckport loadhist binance-lsr-5m     # 导入历史，会先停实例
duckport start binance-lsr-5m
```

## 配置（`config.env`）

| 变量 | 默认 | 说明 |
|---|---|---|
| `METRICS` | 全部 | 采集哪些指标：`top_account`、`global_account`、`top_position`，逗号分隔。没选的列写 NULL |
| `SYMBOL_TYPES` | 全部 | 合约范围，见下 |
| `PROXY_URLS` | 空 | 代理池，逗号分隔；`direct` 表示直连。为空时用 `PROXY_URL`，两者都空则直连 |
| `REQUESTS_PER_5M` | 800 | 每个出口 IP 每 5 分钟最多发多少次多空比请求（上限 1000） |
| `START_DATE` | 2021-01-01 | loadhist 的历史起点 |
| `WATERMARK_MAX_LAG_SECONDS` | 2400 | `duckport status` 判断滞后的阈值 |

### 合约范围 `SYMBOL_TYPES`

只采 USDT 计价、状态为 TRADING 的永续（`PERPETUAL` 和 `TRADIFI_PERPETUAL`）。在此之内按标签过滤，
不区分大小写，逗号分隔：

- `crypto`、`tradifi`：合约类型
- `COIN`、`EQUITY`、`HK_EQUITY`、`COMMODITY`、`INDEX`、`PREMARKET` ……：exchangeInfo 的 `underlyingType`
- `Meme`、`AI`、`DeFi`、`Layer-1` ……：exchangeInfo 的 `underlyingSubType`
- `BTCUSDT`：具体合约

前面加 `-` 表示排除。命中任一包含项（没写包含项则视为全部）且不命中任何排除项的合约才采集。例：

```bash
SYMBOL_TYPES=crypto,-Meme          # 加密合约，去掉 Meme
SYMBOL_TYPES=tradifi,-PREMARKET    # 股票、商品等，去掉盘前合约
SYMBOL_TYPES=BTCUSDT,ETHUSDT       # 只要两个
```

启动时若某项一个合约都没命中，日志会提示（多半是拼错）。loadhist 处理早已下架、exchangeInfo 里查不到的合约时，
把它们当作 `crypto` / `COIN`、没有子类型。

### 限额与代理池

币安对 `/futures/data/` 这组接口按 IP 限频（文档：每 IP 每 5 分钟 1000 次）。插件每个合约每个指标一次请求
（落后多时按 500 个点一页翻页），每个代理各自记一个 5 分钟滑动窗口，`REQUESTS_PER_5M` 用满就换下一个代理，
都满了就等。

- 收到 429 / 418 的代理按 `Retry-After`（默认 60 / 600 秒）停用，并把它当前窗口记满。
- 连续 3 次网络错误的代理停用，时间从 8 秒起翻倍，最长 5 分钟；成功一次即恢复。
- 每轮结束的日志里有每个代理的窗口用量、请求数、错误和限流次数。

一轮的请求数约为 合约数 × 指标数。全部 USDT 永续（约 770 个）× 3 个指标 ≈ 2300 次：一个代理约 15 分钟一轮，
两个约 7 分钟。少选指标、缩小合约范围或多加代理都能缩短一轮。

## 实时采集

- 每轮从 5 分钟整点后 4 分钟开始（实测一个点在标签时刻后约 2.5 分钟发布，之后不再变化）；一轮跑不完 5 分钟就接着下一轮。
- 每个合约从它在表里的最新一行接着取；表里最近 30 天没有它的数据就从 30 天前取（REST 只给 30 天）。
- 一个时刻要等所选指标都到齐才写；15 分钟后仍缺的，缺的列写 NULL。三个接口各自会跳点（成交稀少的 TradFi 合约尤其多），
  实测过了几分钟还没有的点之后也不会再出现。表按键去重，写过的行不会再补列。
- 水位：每个合约算到“有点在等齐就停在它前一格，否则就是币安已发布的最新时刻（本轮开始前 4 分钟所在的 5 分钟点）”，
  取所有合约中最早的。本身跳点的稀疏合约不拖水位；正常情况下水位落后 25 分钟以内。

## 历史导入（loadhist）

```bash
duckport loadhist binance-lsr-5m            # 导入
duckport loadhist binance-lsr-5m --dry-run  # 只打印计划
```

1. data.binance.vision 的每日 `metrics` 归档：每个合约从 `START_DATE` 或它在表里的最新一天起，到昨天为止，按天写入。
   任一文件下载失败就停下，重跑会从断点接着来。
2. 最近 30 天内（且不早于 `START_DATE`）表里的空洞用 REST 补。REST 也没有的点（大多是合约本身跳点）每次重跑都会再查一遍，但写不进任何数据。
3. 推进水位。

只插入缺的行，已有行不改。可以重复执行。

归档的已知情况（源文件如此）：2021-01 至 2021-11 只有 BTCUSDT；2021-12-31 至 2022-01-18 除 BTCUSDT 外为空；
2022 年大户两列基本为空；每天零星缺几个点。REST 的大户账户数多空比和归档对同一时刻相差约 0.02%（REST 4 位小数，
差值不止于舍入），持仓量多空比只差在舍入。

## 开发

```bash
uv venv && uv pip install -e '.[test]'
TZ=UTC .venv/bin/python -m pytest
```
