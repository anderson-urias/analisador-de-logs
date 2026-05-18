# Pipeline de Auditoria de Logs de Acesso Web

---

## Visão Geral

Este projeto implementa uma pipeline de dados completa para **auditoria de segurança e governança** de logs de acesso a servidores web. O objetivo é transformar registros brutos (não estruturados) em inteligência acionável, demonstrando na prática os conceitos das disciplinas do semestre.

**Dataset:** [Web Server Access Logs — Kaggle](https://www.kaggle.com/datasets/eliasdabbas/web-server-access-logs)  
Logs Nginx do e-commerce iraniano **zanbil.ir** · Janeiro de 2019 · 3,3 GB · ~10,3 milhões de registros

---

## Problema Abordado

Organizações que operam servidores web geram milhões de registros de acesso por dia. Sem uma arquitetura de dados adequada, esses registros ficam inacessíveis e criam três problemas críticos:

1. **Invisibilidade de Ameaças** — impossível identificar varreduras, força bruta ou picos de IPs maliciosos
2. **Falta de Cruzamento de Dados** — os logs não conversam com bases de controle (listas negras, hostnames)
3. **Risco de Governança (LGPD)** — IPs são dados pessoais; sem arquitetura definida não há controle de retenção ou anonimização

---

## Arquitetura da Solução

A pipeline segue o padrão **Arquitetura Medallion** (Bronze → Silver → Gold), combinando armazenamento colunar com banco relacional de controle — arquitetura híbrida conforme exigida na Fase 2 do projeto.

```
┌─────────────────────────────────────────────────────────────┐
│                     BRONZE (Bruto)                          │
│           data/data_bronze/access.log (3,3 GB)              │
│              Nginx Combined Log Format · texto puro         │
└──────────────────────────┬──────────────────────────────────┘
                           │  transform.py
                           ▼
┌─────────────────────────────────────────────────────────────┐
│                     SILVER (Estruturado)                    │
│         data/data_silver/web_server_logs/                   │
│      Particionado: ano= / mes= / dia=                       │
│      Formato: Parquet (snappy) · 212 arquivos · 237 MB      │
└──────────────────────────┬──────────────────────────────────┘
                           │  load.py  +  data/control.db
                           ▼
┌─────────────────────────────────────────────────────────────┐
│                     GOLD (KPIs Agregados)                   │
│               data/data_gold/*.parquet                      │
│               8 indicadores de auditoria prontos            │
└──────────────────────────┬──────────────────────────────────┘
                           │  dashboard.py
                           ▼
              ┌────────────────────────┐
              │   Streamlit Dashboard  │
              │        localhost       │
              └────────────────────────┘

┌─────────────────────────────────────────────────────────────┐
│                  CONTROLE (SQL Relacional)                  │
│                  data/control.duckdb (DuckDB)               │
│   • hostnames — DNS reverso de todos os IPs únicos          │
│   • ip_blacklist — IPs bloqueados com rastreabilidade       │
└─────────────────────────────────────────────────────────────┘

              ┌────────────────────────────────────────┐
              │  common/logger_config.py               │
              │  Formatter padronizado · usado por     │
              │  todos os scripts da pipeline           
              └────────────────────────────────────────┘
```

### Por que Parquet e não SQL para os logs?

| Critério | SQL (ex: PostgreSQL) | Parquet (Data Lake) |
|---|---|---|
| Volume (bilhões de linhas) | Lento, caro | Eficiente (colunar) |
| Consultas analíticas (GROUP BY) | Lento sem índices | Nativo |
| Particionamento por data | Complexo | Nativo (diretórios) |
| Custo de armazenamento | Alto | Baixo (~14x compressão snappy) |
| Leitura paralela de múltiplos arquivos | Não nativo | PyArrow Dataset (paralelo, sem lista intermediária de DataFrames) |
| Dados de controle (lookup) | Ideal | Não adequado |

O **DuckDB** foi escolhido para os dados de controle por sua natureza relacional e necessidade de lookups por chave primária (IP). Tentar armazenar 10M+ registros de log em SQL geraria índices gigantescos e degradaria as consultas analíticas de `GROUP BY`. Os logs, por volume e natureza analítica, vão para Parquet — equivalente local a um **Data Lake/Data Lakehouse** (BigQuery/GCS em produção). A arquitetura híbrida (Parquet + DuckDB) é o padrão adotado por plataformas como o Databricks Delta Lake: armazenamento colunar para o volume analítico, relacional para os metadados de controle.

---

## Disciplinas do Curso Aplicadas

### Programação Orientada a Objetos

| Classe | Arquivo | Responsabilidade |
|---|---|---|
| `EntidadeLog` | transform.py | Dataclass com o schema Silver pós-transformação; instanciada no primeiro chunk via flag `_entity_logged` como prova de POO sem custo de performance |
| `Leitor` | transform.py | Lê o arquivo bruto em chunks de 50.000 linhas (abstrai o I/O) |
| `Processador` | transform.py | Orquestra todas as transformações, instancia a `EntidadeLog` e persiste o Silver |
| `Carregador` | load.py | Enriquece os dados com DNS reverso via `np.select` vetorizado e gera os 8 KPIs Gold |

Cada classe tem responsabilidade única (SRP). As funções de transformação (`extrai_browser`, `extrai_os`, `extrai_dispositivo`, etc.) são funções puras compostas pelo `Processador`. A `EntidadeLog` representa o schema da camada Silver — seus campos derivados (`method`, `endpoint`, `browser`, `device_type`, etc.) são declarados como `Optional` e preenchidos pelo `Processador` antes da instanciação, provando o pilar de POO sem instanciar a classe 10 milhões de vezes.

### Banco de Dados

- **DuckDB** (`data/control.duckdb`) — banco relacional embarcado para dados de controle
  - Tabela `hostnames`: mapeamento IP → hostname via DNS reverso
  - Tabela `ip_blacklist`: registro de IPs suspeitos com data e motivo
- Módulo `common/db_utils.py`: abstração de conexão, inserção em bulk e consulta via DataFrame

### Big Data

- **Particionamento temporal** por `ano/mes/dia` — permite pruning de partição em consultas; exclusão de dados por período sem varrer o dataset inteiro
- **Leitura em chunks** de 50.000 linhas — processa 3,3 GB sem carregar tudo na memória; o `Leitor` abstrai o I/O com `pd.read_csv(..., chunksize=50000)`
- **Formato colunar** (Parquet + Snappy): 3,3 GB → 237 MB (~14x compressão); leitura de colunas individuais sem deserializar o arquivo completo
- **PyArrow Dataset** na leitura Silver: `pyarrow.dataset.dataset()` lê os 212 parquets em paralelo, eliminando a criação de lista intermediária de DataFrames e reduzindo o pico de alocação de memória em relação ao `pd.concat([pd.read_parquet(f) for f in files])`
- **Vetorização com `np.select`**: a classificação de hostname (Bot-Google, Rede Iraniana, Cloud/Datacenter, etc.) usa operações vetorizadas sobre colunas inteiras no lugar de `apply(axis=1)`, eliminando o loop Python linha a linha sobre 10M registros
- Arquitetura **portável para nuvem**: substituir o diretório local por GCS/S3 e o DuckDB por MotherDuck mantém toda a lógica de pipeline intacta

### Governança de Dados (LGPD)

- **Separação por camadas**: Gold contém apenas agregações — IPs individuais não chegam ao dashboard
- **Retenção controlada**: particionamento por data permite exclusão cirúrgica por período
- **Rastreabilidade**: tabela `ip_blacklist` registra quem foi bloqueado, quando e por quê
- **Contextualização sem exposição**: cruzamento com `hostnames` categoriza o tráfego sem expor IPs brutos

### Sistema de Logging

Todos os scripts da pipeline utilizam um formatter padronizado via `common/logger_config.py`, que configura um `StreamHandler` com o padrão:

```
YYYY-MM-DD HH:MM:SS | LEVEL    | mensagem
```

Decisão de design: cada script cria seu próprio logger nomeado (`pipeline.transform`, `pipeline.load`, `common.db_utils`, etc.) com `propagate=False`, evitando duplicação de mensagens no logger raiz. Os módulos `common/` também usam `setup_logger`, garantindo que utilitários internos apareçam no mesmo formato nos logs. O orquestrador `main.py` envolve cada estágio em `try/except` com `sys.exit(1)` em caso de falha, garantindo que erros não passem silenciosamente.

Eventos cobertos pelos logs:
- Busca e contagem de arquivos Bronze encontrados
- Contagem de timestamps inválidos convertidos para `NaT`
- Total de registros carregados e pós-merge em cada etapa
- Contagem de duplicatas removidas em `setup_db`
- Confirmação individual de cada KPI Gold salvo
- Erros de DDL e inserção no DuckDB com rastreamento de exceção
- Tempo total de execução da pipeline completa

---

## Estrutura do Projeto

```
.
├── main.py                  # Orquestrador da pipeline completa
├── transform.py             # Bronze → Silver (POO: Leitor, Processador, EntidadeLog)
├── load.py                  # Silver → Gold (POO: Carregador + 8 KPIs)
├── setup_db.py              # Inicialização do banco de controle DuckDB
├── dashboard.py             # Dashboard Streamlit (5 abas de auditoria)
├── requirements.txt
├── common/
│   ├── db_utils.py          # Utilitários DuckDB (DDL, bulk insert, query via DataFrame)
│   ├── transform_utils.py   # Utilitários de leitura Bronze e escrita Silver (Parquet)
│   └── logger_config.py     # Formatter padronizado usado por todos os scripts
└── data/                    # Ignorado pelo .gitignore
    ├── data_bronze/
    │   ├── access.log           # Bronze: logs brutos (3,3 GB)
    │   └── client_hostname.csv  # DNS reverso pré-computado
    ├── data_silver/             # Silver: parquets particionados por ano/mes/dia
    ├── data_gold/               # Gold: 8 KPIs agregados
    └── control.duckdb           # DuckDB: dados de controle (hostnames, ip_blacklist)
```

---

## KPIs Gerados (camada Gold)

| Arquivo | Indicador |
|---|---|
| `kpi_top_ips.parquet` | Top 1.000 IPs por volume + hostname + categoria de origem |
| `kpi_status_codes.parquet` | Distribuição de status HTTP por dia |
| `kpi_device_type.parquet` | Volume por tipo de dispositivo (Bot / Mobile / Desktop / Tablet) |
| `kpi_top_bots.parquet` | Top 100 bots identificados por hostname |
| `kpi_endpoints.parquet` | Top 50 prefixos de endpoint acessados |
| `kpi_hourly_traffic.parquet` | Volume de acessos por hora do dia |
| `kpi_top_products.parquet` | Top 200 produtos mais acessados (ID extraído da URL) |
| `kpi_error_404.parquet` | Top 100 endpoints com mais erros 404 |

---

## Como Executar

### Pré-requisitos

```bash
python -m venv venv
source venv/bin/activate       # Linux/Mac
# venv\Scripts\activate        # Windows
pip install -r requirements.txt
```

Baixar o dataset do Kaggle e colocar em `data/data_bronze/`: `access.log` e `client_hostname.csv`.

### Pipeline completa

```bash
python main.py
```

### Ou etapa por etapa

```bash
python setup_db.py             # 1. Cria o banco de controle (~1s)
python transform.py            # 2. Bronze → Silver
python load.py                 # 3. Silver → Gold (KPIs agregados)
streamlit run dashboard.py     # Dashboard em localhost
```

---

## Evolução Futura: Polars

Pretendo estudar e migrar o processamento para **Polars**, biblioteca DataFrame implementada em Rust com modelo de execução *lazy* (avaliação postergada). Comparado ao Pandas, o Polars gerencia melhor a memória — especialmente em datasets que se aproximam ou excedem a RAM disponível — e apresenta menor tempo de execução graças ao paralelismo nativo entre colunas e ao planejador de consultas embutido. Em um cenário real de produção executado na nuvem (ex: Cloud Run, AWS Lambda ou Databricks), menor tempo de CPU e menor footprint de memória se traduzem diretamente em menor custo operacional, tornando a migração técnica e economicamente justificada mesmo para volumes modestos.

---

## Nota sobre o DNS Reverso

Em produção, a resolução de hostname seria automatizada com `socket.gethostbyaddr(ip)`. O `client_hostname.csv` é uma versão pré-computada do dataset, obtida junto ao Kaggle.
