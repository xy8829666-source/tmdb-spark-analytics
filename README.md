# TMDB 电影分析与双实现核对 · TMDB Spark Analytics

A reproducible Scala and Apache Spark project that compares 19 RDD and DataFrame analyses on synthetic movie records. It checks differences by business key and renders an optional local ECharts dashboard.

同一份电影数据，换一种 Spark 写法会得到相同的统计结果吗？这里用 Scala 分别实现 RDD 和 DataFrame 两条计算路径，按电影 ID、题材或年份逐项比对，定位去重、过滤和分母选择造成的偏差。

**112 条合成记录 · 19/19 组对照通过 · 5/5 项 Python 独立检查通过** · [CI 记录](https://github.com/xy8829666-source/tmdb-spark-analytics/actions/workflows/verify-synthetic.yml)

[单机规模实验](docs/scale-experiment.md)将合成输入扩大到 1,120 和 11,200 条。三个规模各运行三轮，全部通过 19 组对照。输入扩大 100 倍时，整条流程的耗时中位数从 14.66 秒变为 18.39 秒，shuffle 写入量约为基准的 34 倍。

| 验证方式 | 合成样例的核对结果 |
| --- | --- |
| [逐项比较](src/main/scala/tmdb/app/CompareResults.scala) | 38 份输出组成 19 对，按约定精度比较，差异为 0。 |
| [Python 独立检查](scripts/verify_sample.py) | 复核题材、片长、预算与营收、题材占比及年度覆盖。以 A11 为例，两种实现都保留了预算和营收均为正的 100 条记录。 |
| [故意制造差异](scripts/verify_edges.py) | 在副本中将一个计数加 1，比较器只报告 A01 的一处差异并返回非零退出码。 |

两条实现可能共享同一处口径错误，因此另用 Python 检查关键结果。**数据全部为合成样例**，仅用于验证计算流程，不能据此推断真实市场趋势。

![合成样例的题材分布](screenshots/genre-counts.png)

## 数据流

```mermaid
flowchart TD
    G["Python 合成生成器"] --> C["112 条示例 CSV"]
    C --> Q["字段和 ID 审计"]
    Q --> R["Spark RDD · A01–A19"]
    Q --> D["Spark DataFrame · A01–A19"]
    R --> J["两组各 19 份 JSON"]
    D --> J
    J --> V["按业务键比较和差异报告"]
    V -->|通过| E["本地 ECharts 看板"]
    V -->|不一致| F["非零退出并记录差异"]
    J --> E
    J --> P["Python 独立核对 5 项"]
    V --> P
    C --> P
```

[来源登记](PROVENANCE.md) 覆盖 44 个 Scala 主程序文件、独立的测试监听器、脚本、样例、资源和许可文件。

## 从 CSV 到看板

1. `src/main/scala/tmdb/common/Core.scala` 定义 20 列输入。RDD 读取整份文件并用 Univocity 解析。DataFrame 使用 Spark CSV 多行读取和 SQL 类型转换。两边分别解析 JSON 数组。
2. `rdd/` 与 `dataframe/` 各有 19 个任务。两套实现分别使用键值聚合、连接或 Spark SQL 操作，便于发现分母、空数组、重复标签与类型转换造成的差异。
3. `app/` 有五个入口与工具，覆盖输入审计、全量运行、逐项比较、比较器自测和看板生成。主程序合计 44 份 Scala 源文件，包名统一为 `tmdb`。
4. `output/results/` 下的 `rdd`、`dataframe` 各输出 19 份 JSON。`validation` 保存质量检查、差异明细和汇总。结果包含输入中的标题或 ID，使用自备数据时不要共享生成目录。

## 自动验证

[查看 GitHub Actions 运行记录](https://github.com/xy8829666-source/tmdb-spark-analytics/actions/workflows/verify-synthetic.yml) · [查看工作流](.github/workflows/verify-synthetic.yml)

推送到 main、向 main 提交拉取请求或手动触发时，GitHub Actions 在 Ubuntu 上用 JDK 8 重建样本并逐字节比对，然后编译 Scala、运行比较器自测、19 组双实现、5 项 Python 核对、差异反例与边界测试。任何一步失败都会使任务失败。该流程只验证合成数据计算，不检查浏览器中的图表渲染。

CI 还会执行[扩展输入与指标测试](scripts/test_scale.py)，在 112 行基准样本上检查 Spark 任务计数和 shuffle 指标。九次计时实验单独在本地执行，CI 不设速度或内存门槛。

## 环境、运行与测试

本地复测使用 Windows x64、JDK 8、Maven 3.9.9、Scala 2.12.18、Spark 3.5.9，主程序默认为本地两个线程。需要 Maven 和 Java 在 PATH 中，JAVA_HOME 指向 JDK。用 Python 3.9+ 标准库可额外复核样本。第一次解析 Maven 依赖需要可用的依赖源或已具备的缓存。

在项目根目录打开 PowerShell。请用 JDK 8 运行子进程，并将其 java 命令放在 PATH 前端。中文目录下如 Scala 编译器报告输出目录不存在，先统一 Java 启动编码。下面的 JAVA_TOOL_OPTIONS 仅影响本终端及其子进程。若要看图，可先安装 `package.json` 固定的 ECharts 5.6.0。计算和结果比对不依赖 Node.js。

```powershell
npm install --ignore-scripts --no-audit --no-fund
```

编译和运行。首次调试建议逐行执行，前一条非零退出时先检查报错。

```powershell
$env:JAVA_TOOL_OPTIONS = "$env:JAVA_TOOL_OPTIONS -Dfile.encoding=UTF-8"
mvn -B compile dependency:copy-dependencies "-DincludeScope=runtime"
$cp = 'target/classes;target/dependency/*'
java "-Dfile.encoding=UTF-8" -cp $cp tmdb.app.VerifyComparison
java "-Dfile.encoding=UTF-8" -Xmx2g -cp $cp tmdb.app.RunAllAnalyses
python scripts/verify_sample.py
python scripts/verify_edges.py
```

verify_edges.py 会读取默认结果，在 output 的临时子目录创建合成边界数据与结果副本。请先完成上面的主样本流程。脚本不会修改参考输出。

如需在 macOS 或 Linux 尝试运行，类路径分隔符改成冒号。本地复测未覆盖这两个平台。可选命令如下。

```powershell
# 仅重建合成数据。会覆盖项目内的 sample.csv
python scripts/generate_sample.py
# 两个参数分别为输入文件与结果目录
java "-Dfile.encoding=UTF-8" -Xmx2g -cp $cp tmdb.app.RunAllAnalyses data/sample.csv output/results
# 只重做结果核对或在安装 ECharts 后重建页面
java "-Dfile.encoding=UTF-8" -cp $cp tmdb.app.CompareResults output/results
java "-Dfile.encoding=UTF-8" -cp $cp tmdb.app.DashboardBuilder output/results
```

打开 `output/visualization/index.html` 可切换 RDD 与 DataFrame。生成时使用已安装的本地 ECharts 文件，未安装则需先补齐图表依赖再重建页面。不要以真实数据覆盖示例。自备输入尽量放在仓外，去除表头并按 Core 中 fields 规定的列顺序保存 UTF-8 CSV。

## A01～A19 分析口径

两套实现共用字段顺序，各自解析输入。全量入口要求 ID 是唯一的正整数，按数值判重，拒绝表头。多值字段各自在一部电影内按非空名称去重。下表的“已评分”表示 `vote_count > 100` 且 `vote_average` 位于闭区间 [0, 10]。按频次排名时先按次数降序，再按名称或数值升序。金额假定为整数且单位一致，样本只用于验证程序。

| 编号 | 业务问题 | 输入字段 | 过滤条件 | 聚合方式 | 解释边界 |
| --- | --- | --- | --- | --- | --- |
| A01 | 题材有多常见 | genres | 有效题材名 | 展开计数，前 999 | 一片可含多种题材 |
| A02 | 关键词前百有哪些 | keywords | 有效关键词 | 展开计数，前 100 | 不合并近义词 |
| A03 | 哪些预算数额常见 | budget | 正预算 | 按具体数额计频，前 10 | 没有分箱，排名按次数 |
| A04 | 哪些片长出现超过 100 次 | runtime | 片长为正且频次大于 100 | 分钟值计数，前 999 | 正好 100 次不入选 |
| A05 | 哪些公司参与影片多 | production_companies | 有效公司名 | 展开计数，前 10 | 合拍片计入多家公司 |
| A06 | 常用对白语言有哪些 | spoken_languages | 有效语言名 | 展开计数，前 10 | 统计使用语言，区别于原始语言字段 |
| A07 | 预算与评分如何分布 | budget, vote_count, vote_average, id, title | 正预算且已评分 | 每片一个散点 | 受投票门槛影响 |
| A08 | 上映时间与评分如何分布 | release_date, vote_count, vote_average, id, title | 日期有效且已评分 | 每片一个日期与分值对 | 缺日期的电影不计，未按年平均 |
| A09 | 流行度与评分如何分布 | popularity, vote_count, vote_average, id, title | 正流行度且已评分 | 每片一个散点 | 不能推断因果 |
| A10 | 各公司片量和均分如何 | production_companies, vote_average, vote_count | 已评分且有公司名 | 按公司计片数和评分算术平均 | 每片同权，合拍片可重复进入不同组 |
| A11 | 预算与营收如何配对 | budget, revenue, id, title | 两项均大于 0 | 每片一个散点 | 未扣营销费或调整通胀，不能直接推断利润 |
| A12 | 题材数量怎样逐年变化 | release_date, genres | 1960–2015 年且有题材 | 年份与题材计数，题材集合取自全输入 | 只对有题材记录的年份补齐缺失题材为 0，整年缺失则跳过 |
| A13 | 预选题材的片量趋势怎样 | release_date, genres | 1960–2015 年，预选 7 类 | 按年度计数，对实际年份拟合线性斜率 | 预选不保证增长。单年斜率未定义 |
| A14 | 预选上升组的份额如何变化 | release_date, genres | 2005–2015 年，预选 6 类 | 年度题材次数除以当年全部题材次数，再计算斜率 | 分母包括预选组以外的题材，不能预设斜率为正 |
| A15 | 预选下降组的份额如何变化 | release_date, genres | 2005–2015 年，预选 4 类 | 年度份额及其对年份的线性斜率 | 同 A14 的分母，不能预设斜率为负 |
| A16 | 各题材的全局占比是多少 | genres | 有效题材名 | 各类次数除以全部题材出现次数 | 按标签计份额，一片可贡献多次 |
| A17 | 营收与哪些指标线性相关 | revenue, popularity, vote_count, budget, id, title | 每组分别要求营收与对应指标为正 | 逐指标配对，返回散点、样本量和 Pearson 相关系数 | 三组样本可不同。常量或不足两点时系数为 null，零配对无点 |
| A18 | 各题材平均营收是多少 | genres, revenue | 营收为正且题材有效 | 按题材计数、取均值 | 多题材电影全额进入各组，不能累加为总市场 |
| A19 | 年度平均营收是多少 | release_date, revenue | 1960–2015 年且营收为正 | 按年计数、取均值 | 无合格记录的年份省略，金额未做通胀调整 |

A13～A15 的预选集合直接写在对应算子中。A13 包含 Drama、Comedy、Thriller、Action、Horror、Science Fiction 和 Documentary。A14 包含 Horror、Music、Documentary、Science Fiction、Animation 和 Thriller。A15 包含 Comedy、Fantasy、Romance 和 Family。斜率只用实际存在题材记录的年份，单年返回 null。

整数要求相同。浮点绝对误差允许 1e-8，或相对误差不超过 1e-9。比较器按 metric、id、year、name 等已存在的键对齐，检查缺行、重复键及字段差异。A01–A06、A16 还比较排序。任一分析不一致时，全量流程返回非零退出码。两套实现可能共享同一个口径错误，所以另用独立 Python 代码检查五个不变量。

![合成样例的预算与营收](screenshots/budget-revenue.png)

## 本地验证、历史和未知项

| 证据 | 可以得出的结论 |
| --- | --- |
| 2026-12-29 本地构建 | 在隔离副本中，将 Maven 本地仓库初始化为空，从只读文件镜像解析本机已有依赖，编译及比较器自测成功。没有验证从公网冷启动下载。Windows 环境报告缺少 winutils，本地任务仍正常完成。图表库使用已有 ECharts 5.6.0，未重新执行 npm 安装。 |
| 本地合成样本 | 生成器可按字节重建样例。112 条记录生成 38 份 JSON 结果，全部 19 组对照通过，差异为 0。另用 Python 分别复核两套输出。A01 为 12 种题材，其中 Drama 计 38 次。A04 的 95 分钟计 103 次。A11 有 100 个有效点。A16 占比和约为 1。A19 有 56 年。 |
| 反例和边界 | 在临时输出里将 DataFrame 的 A01 一个计数增加 1，仅 A01 检查失败且进程返回非零。重复数字 ID 被拒绝。空日期、无电影年份、缺失预算或营收、常量相关和仅一个有效年份均有断言。稀疏与单年夹具分别对照 19 组，单年斜率为 null。 |
| 历史真实数据 | 历史工程的汇总记录显示 19 组通过。未重新计算原 CSV，未附其记录或派生结果。两张图取自上轮合成样例看板，仅作界面参考。 |
| 本地未验证 | 真实市场趋势、历史结果能否重现、所有异常值的处理、HDFS、跨平台及集群规模表现均无本地复测结论。双实现可能存在共同的统计错误，5 项独立检查不能穷尽全部口径。 |

## 我的贡献与 AI 辅助说明

我负责 RDD 实现、DataFrame 实现和测试。两套算子分别完成相同的统计任务，通过业务键对齐结果，检查记录缺失、重复键、排序和统计口径差异。AI 工具辅助代码生成、测试和调试。上表记录的是对当前合成样例执行的自动化复测。

## 来源与许可

相关课程已结课，我确认本版本全部项目代码均可由我公开。代码采用 [Apache License 2.0](LICENSE)（`Apache-2.0`）。[来源登记](PROVENANCE.md) 说明各模块的作用及输入范围。[第三方说明](LICENSE.md) 单独列出 ECharts、Spark 和其他依赖的使用边界。

本演示只附合成数据，不包含或授权历史电影数据，也不访问 TMDB API。**本项目与 TMDB 无隶属关系，未获 TMDB 认证或背书。** 真实输入可能使标题和标识进入本地输出，请勿把这些生成结果随工程公开。

## 性能与扩展性

当前默认使用本地两个线程和 4 个 SQL shuffle 分区，适合教学量级。以下是扩大数据量时的改造方案，尚未做集群压测。

| 现有瓶颈 | 数据量扩大后的处理方式 |
| --- | --- |
| [读取层](src/main/scala/tmdb/common/Core.scala) 用 `wholeTextFiles` 将一个文件整体读入内存。单个大文件限制并行度，CSV 还包含带引号的换行。 | 先按完整记录切成大小适中的多个文件，校验多行字段，再写成 Parquet。按查询常用的年份范围分区，保留缺失年份，避免按电影 ID 建大量小分区。 |
| [A11](src/main/scala/tmdb/rdd/RDD_A11_BudgetVsRevenue.scala) 会排序并 `collect` 明细。DataFrame 的 `rows` 也会收集到驱动端，比较器和看板再读取整份 JSON。 | 将两套明细分区落盘，分别检查重复键，再用业务键全外连接定位缺行和数值差异。驱动端只接收汇总、有限差异样本和看板预览。完整数据仍参与比对。 |
| 题材展开会增加记录数，后续按键聚合和全局排序可能产生大量 shuffle。 | 先筛选、裁列并在电影内去重。RDD 用 `reduceByKey` 做局部聚合。只对确需排名的结果排序，按 Spark UI 中的分区大小、溢写和任务耗时调整分区数，检查热门题材的数据倾斜。 |

现有[实验记录与复现命令](docs/scale-experiment.md)提供耗时、峰值内存、任务数和 shuffle 读写量的基线。下一步可保持行数不变，单独比较输入分片对并行度的影响，改造前后都要复核同一组输出。
