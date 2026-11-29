# 界声译制·普通话配音片段联检

基础设施 / 数据库 · 分索引 Top-K 阈值查询 · 小型纯后端服务

界声译制有 18 名编辑和录音助理，语速标注组、收音复核组和词表校对组分别给候选配音片段评分。排班前剪辑助理需要交一份可用片段短名单。过去逐表导出后人工拼接排名，只有单项排得够前的片段才会入围，同分时交接结果随表格顺序变化，权重一改还要完整重扫。本系统从同一版本的三份分数衍生有序索引，向剪辑导演交付精确候选和可核对的截停证据。

## 模块

1. 配音片段评分清单
2. 分项倒序索引
3. 阈值选段
4. 全扫对照回执

## 核心机制

同一批评分只构建一套持久化共享索引集（`index_sets` + `clip_scores`），三个复合降序索引按语速、收音和词表分别逐位读取，同一周期内的多次联检复用该索引集，不再为每个任务重建临时表。Python 只对首次见到的片段按主键补全并计算非负整数加权分。第 K 名严格高于当前分数上界时可停止，同分按编号升序。另用一次独立 SQL 全量排序核对实际候选。

### 索引集生命周期

1. 首次联检入队时自动触发构建；也可由操作员 POST `/api/index-sets/rebuild` 显式重建。
2. 新索引集以 `building` 状态旁路费建，分块写入、分块核对，进度（已写行数、核对阶段与游标）逐块落库；worker 中断或换机器后从已核对位置续建，租约过期可由任意节点认领接手。
3. 核对分四层：物理行数、三项分值逐条比对、三个有序索引各自按游标全量扫描比对原评分。全部通过（`verify_stage=4`）后在单事务内把旧激活集置 `retired`、新集置 `active`，一次性切换。
4. 每个任务开跑时把所用索引集钉在 `runs.index_set_id`：在跑的任务沿用开跑时那套，租约过期换机器接手也不变；重建期间未开始的任务保持 `queued`，选段不被阻断。
5. 旧索引集等所有 `queued/running` 引用结束才删除物理索引行（元数据保留为 `dropped`）。
6. 任务详情、导出证据和 `/api/index-sets` 都可查到每次选段用的是哪一代索引集及其评分校验和。

三个指标都覆盖同一套片段，每项是 0 到 100 整数。索引存放在同一 MySQL 实例的持久共享表，按索引集隔离。请求逐项读取的数量是查询调用计数。全扫用于交付对照。

## 启动

```bash
cp .env.example .env
docker compose up --build -d --wait
docker compose exec -T backend python -m scripts.seed_demo
```

API 网关 `http://127.0.0.1:18478`。直接后端端口为 `19478`，数据库端口为 `17978`。
查看 `/health`、`/api/profile` 和 `/openapi.json`。各端口默认仅监听本地回环地址。

| 服务 | 职责 |
|---|---|
| gateway | NGINX API 反向代理 |
| backend | Python 3.11、FastAPI、Pydantic、SQLAlchemy |
| worker | SQL 持久队列、业务执行和运行证据 |
| db | MySQL 8.0 / 输入、任务、证据和审计 |
| redis | Worker 心跳与依赖健康 |

## 演示权限

三个账户共用本地演示密码 `Xuzhe-lab-2026`。关闭 `SEED_DEMO` 后启动时跳过演示种子。
如需接入其他客户端，使用实际配置覆盖示例签名密钥及数据库口令。

| 账户 | 能力 |
|---|---|
| `viewer@demo.local` | 读取输入、任务和下载已完成证据 |
| `operator@demo.local` | 读取并提交输入和执行任务 |
| `admin@demo.local` | 以上权限及读取审计记录 |

## 业务交班剧本

1. 访问 `http://127.0.0.1:18478/health`，确认数据库与 worker 就绪。
2. POST `/api/auth/login` 取得操作员 JWT。随后的鉴权请求使用 `Authorization: Bearer <access_token>`。
3. GET `/api/batches` 获取交班样本 ID，再 GET `/api/batches/{id}` 读取输入和校验和。
4. POST `/api/batches` 保存这次交班快照，请求示例如下。
5. POST `/api/runs` 携带 `{"input_id":"<新批次 ID>"}` 创建后台执行。
6. GET `/api/runs/{id}` 直到状态为 `succeeded`，检查证据。
7. GET `/api/runs/{id}/export` 下载 JSON。管理员可以从 `/api/audit` 查到创建、排队和完成记录。

```json
{
  "label": "交班验证",
  "data": {
    "recording_batch": "DUB-SC27",
    "clips": [
      {
        "code": "DUB-18A",
        "timing": 96,
        "cleanliness": 95,
        "terminology": 97
      },
      {
        "code": "DUB-18B",
        "timing": 95,
        "cleanliness": 97,
        "terminology": 96
      },
      {
        "code": "DUB-18C",
        "timing": 100,
        "cleanliness": 90,
        "terminology": 89
      },
      {
        "code": "DUB-18D",
        "timing": 91,
        "cleanliness": 100,
        "terminology": 89
      },
      {
        "code": "DUB-18E",
        "timing": 91,
        "cleanliness": 89,
        "terminology": 100
      },
      {
        "code": "DUB-18F",
        "timing": 83,
        "cleanliness": 81,
        "terminology": 85
      },
      {
        "code": "DUB-18G",
        "timing": 87,
        "cleanliness": 83,
        "terminology": 77
      },
      {
        "code": "DUB-18H",
        "timing": 80,
        "cleanliness": 85,
        "terminology": 85
      },
      {
        "code": "DUB-18J",
        "timing": 89,
        "cleanliness": 90,
        "terminology": 80
      },
      {
        "code": "DUB-18K",
        "timing": 60,
        "cleanliness": 96,
        "terminology": 70
      },
      {
        "code": "DUB-18L",
        "timing": 80,
        "cleanliness": 80,
        "terminology": 82
      },
      {
        "code": "DUB-18M",
        "timing": 74,
        "cleanliness": 77,
        "terminology": 78
      }
    ],
    "weights": {
      "timing": 1,
      "cleanliness": 1,
      "terminology": 1
    },
    "top_k": 2
  }
}
```

## 目录与配置

- `backend/src/domain/` 包含业务规格、输入、样本和机制实现。
- `backend/src/routes/`、`services/`、`repositories/` 对应接口、执行和存取。
- `backend/src/models.py` 定义用户、批次、任务、运行证据与审计表。
- `backend/src/constants.py` 和 OpenAPI 定义角色与运行状态。任务状态依次为 queued、running、succeeded 或 failed。
- `.env.example` 包含回环端口、数据库驱动、Redis 地址、JWT 与 seed 配置。
- 开发时可以用 `docker compose up -d --build backend worker` 单独迭代 Python 服务。BI 或其他下游可读取导出的 JSON。
- 停止并清除本次演示数据使用 `docker compose down -v --remove-orphans`。

## 许可证

本批项目使用 MIT License，见 LICENSE。
