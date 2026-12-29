# 项目许可、数据及第三方说明

本项目代码采用 **Apache License 2.0**（SPDX 标识 `Apache-2.0`），完整条款见 [LICENSE](LICENSE)。相关课程已结课，我已确认本版本中全部项目代码均可由我公开。实现分工、演示数据和依赖的来源见 [PROVENANCE.md](PROVENANCE.md)。

## 数据与展示

- 随附的 `data/sample.csv` 由 `scripts/generate_sample.py` 创建，共 112 条合成记录。题材、金额和年份用于检验统计流程。
- 两张看板截图展示合成结果。工程未附原始电影 CSV、真实数据输出、海报、学校材料或历史交付物。项目代码许可不授予原数据的获取或再分发权。
- 历史下载渠道和条款没有在此版本中独立核验。如改用真实电影数据，需自行确认来源、用途、署名和分发条件。自备数据和输出应留在发布目录之外。
- 本地演示不调用 TMDB API。项目与 TMDB 无隶属关系，未获 TMDB 认证或背书。

## 软件依赖

计算依赖 [Apache Spark](https://spark.apache.org/)、[Scala](https://www.scala-lang.org/)、Jackson、json4s、Univocity、SLF4J 和 Log4j 等。版本以 [pom.xml](pom.xml) 及 Maven 依赖树为准，依赖分别遵循各自的条款。

看板使用 Apache ECharts 5.6.0，见上游的 [Apache-2.0 许可及随附声明](https://github.com/apache/echarts/blob/5.6.0/LICENSE) 和 [NOTICE](https://github.com/apache/echarts/blob/5.6.0/NOTICE)。仓库只声明依赖，未打包压缩 JS 或 JAR。构建器可把本机安装的图表库复制至被忽略的看板输出目录。如另行分发生成的页面，需按所用版本保留相应许可、署名、NOTICE 和适用的修改说明。
