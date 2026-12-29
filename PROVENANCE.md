# 来源登记 · TMDB Spark Analytics

**相关课程已结课。我已确认当前版本的全部项目代码均可由我公开，并采用 [Apache License 2.0](LICENSE)（`Apache-2.0`）。** 这项确认针对本项目代码。历史电影数据、第三方软件和商标仍有各自的权利边界。

## 贡献与范围

我负责 RDD 实现、DataFrame 实现和测试，AI 工具辅助代码生成、测试和调试。以下清单用于定位模块和核对发布范围，不对每行代码的具体作者或个人编写比例作推断。

| 部分 | 来源与用途 | 本版本范围 |
| --- | --- | --- |
| 两组算子 | 课程工程中的 RDD 和 DataFrame 实现 | 19 对可公开的项目代码 |
| 公共层及入口 | 从课程工程提取，适配独立构建和合成样本 | 公共层 1 个文件、入口和工具 5 个文件 |
| 独立验证 | 整理期间加入的 Python 脚本 | 合成样本生成、独立检查、差异反例和边界测试 |
| 本地规模实验 | 在公开样本基础上补充，AI 工具辅助编写和执行 | 复用 44 个主程序源码文件，另用一个测试监听器记录 Spark 汇总计数。只公开合成数据的测量摘要。 |
| 输入与图示 | 本地生成的 112 条合成记录和基于这些记录的看板截图 | 不附真实数据、学校材料或历史输出 |
| 第三方库 | Spark、Scala、ECharts 及其依赖 | 仅提供依赖声明，详见 [LICENSE.md](LICENSE.md) |

## 分析模块

以下路径均位于 `src/main/scala/tmdb/`。各项业务问题和统计边界见 [README](README.md)。

| 任务 | RDD 实现 | DataFrame 实现 |
| --- | --- | --- |
| A01 | [`rdd/RDD_A01_GenreDistribution.scala`](src/main/scala/tmdb/rdd/RDD_A01_GenreDistribution.scala) | [`dataframe/DF_A01_GenreDistribution.scala`](src/main/scala/tmdb/dataframe/DF_A01_GenreDistribution.scala) |
| A02 | [`rdd/RDD_A02_KeywordTop100.scala`](src/main/scala/tmdb/rdd/RDD_A02_KeywordTop100.scala) | [`dataframe/DF_A02_KeywordTop100.scala`](src/main/scala/tmdb/dataframe/DF_A02_KeywordTop100.scala) |
| A03 | [`rdd/RDD_A03_BudgetTop10.scala`](src/main/scala/tmdb/rdd/RDD_A03_BudgetTop10.scala) | [`dataframe/DF_A03_BudgetTop10.scala`](src/main/scala/tmdb/dataframe/DF_A03_BudgetTop10.scala) |
| A04 | [`rdd/RDD_A04_RuntimeDistribution.scala`](src/main/scala/tmdb/rdd/RDD_A04_RuntimeDistribution.scala) | [`dataframe/DF_A04_RuntimeDistribution.scala`](src/main/scala/tmdb/dataframe/DF_A04_RuntimeDistribution.scala) |
| A05 | [`rdd/RDD_A05_CompanyTop10.scala`](src/main/scala/tmdb/rdd/RDD_A05_CompanyTop10.scala) | [`dataframe/DF_A05_CompanyTop10.scala`](src/main/scala/tmdb/dataframe/DF_A05_CompanyTop10.scala) |
| A06 | [`rdd/RDD_A06_LanguageTop10.scala`](src/main/scala/tmdb/rdd/RDD_A06_LanguageTop10.scala) | [`dataframe/DF_A06_LanguageTop10.scala`](src/main/scala/tmdb/dataframe/DF_A06_LanguageTop10.scala) |
| A07 | [`rdd/RDD_A07_BudgetVsRating.scala`](src/main/scala/tmdb/rdd/RDD_A07_BudgetVsRating.scala) | [`dataframe/DF_A07_BudgetVsRating.scala`](src/main/scala/tmdb/dataframe/DF_A07_BudgetVsRating.scala) |
| A08 | [`rdd/RDD_A08_ReleaseDateVsRating.scala`](src/main/scala/tmdb/rdd/RDD_A08_ReleaseDateVsRating.scala) | [`dataframe/DF_A08_ReleaseDateVsRating.scala`](src/main/scala/tmdb/dataframe/DF_A08_ReleaseDateVsRating.scala) |
| A09 | [`rdd/RDD_A09_PopularityVsRating.scala`](src/main/scala/tmdb/rdd/RDD_A09_PopularityVsRating.scala) | [`dataframe/DF_A09_PopularityVsRating.scala`](src/main/scala/tmdb/dataframe/DF_A09_PopularityVsRating.scala) |
| A10 | [`rdd/RDD_A10_CompanyRatingVsCount.scala`](src/main/scala/tmdb/rdd/RDD_A10_CompanyRatingVsCount.scala) | [`dataframe/DF_A10_CompanyRatingVsCount.scala`](src/main/scala/tmdb/dataframe/DF_A10_CompanyRatingVsCount.scala) |
| A11 | [`rdd/RDD_A11_BudgetVsRevenue.scala`](src/main/scala/tmdb/rdd/RDD_A11_BudgetVsRevenue.scala) | [`dataframe/DF_A11_BudgetVsRevenue.scala`](src/main/scala/tmdb/dataframe/DF_A11_BudgetVsRevenue.scala) |
| A12 | [`rdd/RDD_A12_GenreCountByYear.scala`](src/main/scala/tmdb/rdd/RDD_A12_GenreCountByYear.scala) | [`dataframe/DF_A12_GenreCountByYear.scala`](src/main/scala/tmdb/dataframe/DF_A12_GenreCountByYear.scala) |
| A13 | [`rdd/RDD_A13_FastGrowingGenres.scala`](src/main/scala/tmdb/rdd/RDD_A13_FastGrowingGenres.scala) | [`dataframe/DF_A13_FastGrowingGenres.scala`](src/main/scala/tmdb/dataframe/DF_A13_FastGrowingGenres.scala) |
| A14 | [`rdd/RDD_A14_RisingGenreShare.scala`](src/main/scala/tmdb/rdd/RDD_A14_RisingGenreShare.scala) | [`dataframe/DF_A14_RisingGenreShare.scala`](src/main/scala/tmdb/dataframe/DF_A14_RisingGenreShare.scala) |
| A15 | [`rdd/RDD_A15_DecliningGenreShare.scala`](src/main/scala/tmdb/rdd/RDD_A15_DecliningGenreShare.scala) | [`dataframe/DF_A15_DecliningGenreShare.scala`](src/main/scala/tmdb/dataframe/DF_A15_DecliningGenreShare.scala) |
| A16 | [`rdd/RDD_A16_GenreProportion.scala`](src/main/scala/tmdb/rdd/RDD_A16_GenreProportion.scala) | [`dataframe/DF_A16_GenreProportion.scala`](src/main/scala/tmdb/dataframe/DF_A16_GenreProportion.scala) |
| A17 | [`rdd/RDD_A17_RevenueCorrelation.scala`](src/main/scala/tmdb/rdd/RDD_A17_RevenueCorrelation.scala) | [`dataframe/DF_A17_RevenueCorrelation.scala`](src/main/scala/tmdb/dataframe/DF_A17_RevenueCorrelation.scala) |
| A18 | [`rdd/RDD_A18_AverageRevenueByGenre.scala`](src/main/scala/tmdb/rdd/RDD_A18_AverageRevenueByGenre.scala) | [`dataframe/DF_A18_AverageRevenueByGenre.scala`](src/main/scala/tmdb/dataframe/DF_A18_AverageRevenueByGenre.scala) |
| A19 | [`rdd/RDD_A19_AverageRevenueByYear.scala`](src/main/scala/tmdb/rdd/RDD_A19_AverageRevenueByYear.scala) | [`dataframe/DF_A19_AverageRevenueByYear.scala`](src/main/scala/tmdb/dataframe/DF_A19_AverageRevenueByYear.scala) |

## 公共层与入口

| 文件 | 作用 |
| --- | --- |
| [`app/CompareResults.scala`](src/main/scala/tmdb/app/CompareResults.scala) | 按业务键核对、比较排序和数值容差 |
| [`app/DashboardBuilder.scala`](src/main/scala/tmdb/app/DashboardBuilder.scala) | 从本地结果生成展示页面 |
| [`app/DataAudit.scala`](src/main/scala/tmdb/app/DataAudit.scala) | 输入质量检查与数值 ID 判重 |
| [`app/RunAllAnalyses.scala`](src/main/scala/tmdb/app/RunAllAnalyses.scala) | 协调两套实现和全量核对 |
| [`app/VerifyComparison.scala`](src/main/scala/tmdb/app/VerifyComparison.scala) | 比较器自测 |
| [`common/Core.scala`](src/main/scala/tmdb/common/Core.scala) | 字段、解析、Spark 会话及结果写出 |

## 配套文件

| 文件 | 说明 |
| --- | --- |
| [`data/sample.csv`](data/sample.csv) | 本工程生成的合成数据，无表头、20 列。 |
| [`scripts/generate_sample.py`](scripts/generate_sample.py) | 合成数据生成器。 |
| [`scripts/verify_sample.py`](scripts/verify_sample.py) | 独立验证两套输出中的 5 项不变量。 |
| [`scripts/verify_edges.py`](scripts/verify_edges.py) | 临时夹具及注入差异，测试完成后清理临时结果。 |
| [`scripts/benchmark_scale.py`](scripts/benchmark_scale.py) | 重复生成合成样本并分配唯一数字 ID，始终在临时目录运行完整流程。可选实验使用 [psutil](https://github.com/giampaolo/psutil) 读取子进程 RSS，依赖另行安装。 |
| [`scripts/test_scale.py`](scripts/test_scale.py) | 验证原样本字节、扩展数据和指标异常时的处理。 |
| [`ScaleMetrics.scala`](src/test/scala/tmdb/ScaleMetrics.scala) | 测试目录下的 Spark 监听器，汇总任务和 shuffle 读写量，不输出任务明细。 |
| [`docs/scale-experiment.md`](docs/scale-experiment.md) | 本机合成输入实验的九次观测、复现步骤和推断范围。 |
| [`.github/workflows/verify-synthetic.yml`](.github/workflows/verify-synthetic.yml) | 为独立工程新增的合成数据验证流程，只读检出代码，在运行器中生成临时结果。 |
| [`pom.xml`](pom.xml) | 独立 Scala 和 Spark 构建配置、项目许可声明。 |
| [`package.json`](package.json) | 本地图表库版本和项目许可声明。private 仅防止向 npm 发布包。 |
| [`src/main/resources/tmdb-dashboard.html`](src/main/resources/tmdb-dashboard.html) | 本地合成演示看板模板。 |
| [`src/main/resources/log4j2.properties`](src/main/resources/log4j2.properties) | 本地日志配置，不包含实际日志。 |
| [`screenshots/budget-revenue.png`](screenshots/budget-revenue.png) | A11 合成预算与营收散点图。 |
| [`screenshots/genre-counts.png`](screenshots/genre-counts.png) | A01 合成题材分布图。 |
| [`.gitignore`](.gitignore) | 排除真实输入、输出、依赖和构建缓存。 |
| [`LICENSE`](LICENSE) | Apache License 2.0 官方完整正文。 |
| [`LICENSE.md`](LICENSE.md) | 项目许可范围、第三方库和 TMDB 非背书声明。 |
| [`README.md`](README.md) | 复现命令、分析口径、验证及贡献说明。 |
| [`PROVENANCE.md`](PROVENANCE.md) | 本清单。 |

## 数据与外部组件

历史电影 CSV、其分析结果和学校材料未包含在当前目录。不得用样例测试推断真实电影市场表现。本地演示不调用 TMDB API。ECharts 5.6.0 的 [LICENSE](https://github.com/apache/echarts/blob/5.6.0/LICENSE) 与 [NOTICE](https://github.com/apache/echarts/blob/5.6.0/NOTICE) 属于上游项目。若另行分发图表库或生成物，应按其实际内容处理。
