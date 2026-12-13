# Trabalho final GDBD — Data Lake do meu clube

**Instituição:** CESAR School  
**Especialização:** Engenharia e Análise de Dados  
**Disciplina:** Gerenciamento de Dados para Big Data (GDBD)  
**Integrantes:** Ricardo Fernandes de Almeida — matrícula: 2025000430<br>
**Email:** rfa6@cesar.school<br>
**Clube:** Leicester City FC  
**Temporada:** Premier League 2024/2025

## Arquitetura

Neste trabalho, utilizei o Amazon S3 para armazenar os dados, o Amazon Athena para executar as consultas e transformações SQL e o AWS Glue Data Catalog para manter o catálogo das tabelas. Organizei o Data Lake em três camadas: Raw, Clean e Curated.

```text
Fonte de dados — Premier League 2024/2025
            |
            v
Raw (CSV) — jogos_raw
            | CTAS no Athena: limpeza e conversão de tipos
            v
Clean (Parquet) — jogos_clean
            | CTAS no Athena: visão do Leicester City FC
            v
Curated (Parquet particionado) — jogos_curated_leicester
            |
            v
Consultas analíticas no Athena
```

Bucket utilizado: `s3://gdbd-gbd-trabalho-final-745838911618-4291/`.

| Camada | Prefixo no S3 | Formato | Tabela no Glue Data Catalog | Ferramenta |
|---|---|---|---|---|
| Raw | `jogos/raw/` | CSV | `futebol.jogos_raw` | DDL no Athena |
| Clean | `jogos/clean/` | Parquet | `futebol.jogos_clean` | CTAS no Athena |
| Curated | `jogos/curated/` | Parquet particionado por `year` e `month` | `futebol.jogos_curated_leicester` | CTAS no Athena |

O caminho da Curated corresponde ao informado na instrução de criação; deve ser conferido com `SHOW CREATE TABLE` antes da entrega.

- **Raw:** armazenamento dos dados originais das partidas, mantendo o CSV como fonte de referência.
- **Clean:** conversão da data para `DATE` e dos gols para `INTEGER`, padronização das colunas e exclusão de registros inválidos ou sem placar.
- **Curated:** transformação dos jogos para a perspectiva do Leicester City FC, considerando a posição de mandante ou visitante. A tabela possui as colunas `data`, `adversario`, `casa`, `gols_pro`, `gols_contra`, `pontos`, `year` e `month`. O objetivo é manter uma linha por partida; a unicidade e a correspondência com a Raw ainda precisam ser validadas.

## Decisões

Optei pelo CTAS (Create Table As Select) no Athena pela simplicidade de executar as transformações em SQL e gravar os resultados diretamente no S3, com catalogação das tabelas. Para esse volume reduzido de dados, não foi necessário implementar um Glue Job. Em cenários com transformações mais complexas ou processamento distribuído, um Glue Job com Spark poderia ser uma alternativa.

Mantive o CSV na Raw para preservar os dados originais e utilizei Parquet nas camadas Clean e Curated por seu armazenamento colunar e pela possibilidade de compressão. A compressão Snappy foi definida nas instruções CTAS para reduzir o volume armazenado sem exigir um processamento de descompressão elevado.

Escolhi as chaves `year` e `month` para organizar os jogos por período e permitir que consultas mensais acessem apenas as partições necessárias. Na Curated, também defini a pontuação previamente (3 para vitória, 1 para empate e 0 para derrota), simplificando as consultas analíticas. Essas decisões aplicam os conceitos de organização de Data Lakes, catalogação, qualidade dos dados, processamento SQL e otimização de leitura estudados na disciplina.

## Comparação CSV x Parquet

Para avaliar o impacto do formato de armazenamento e do particionamento, executei duas consultas analíticas no Amazon Athena sobre o Leicester City FC, utilizando a camada Raw (CSV) e a camada Curated (Parquet particionado). A métrica utilizada foi `Data scanned`, obtida em bytes por meio do campo `QueryExecution.Statistics.DataScannedInBytes` da AWS CLI.

### Consulta 1 — Pontos em dezembro de 2024

A primeira consulta calcula os pontos conquistados pelo Leicester em dezembro de 2024. Na Raw, foi necessário converter os tipos, filtrar o clube e o período, identificar se o clube jogou como mandante ou visitante e calcular a pontuação. Na Curated, utilizei a coluna `pontos`, já calculada, e filtrei as partições `year = 2024` e `month = 12`.

| Tabela | Formato | Particionada? | Data scanned |
|---|---|---|---:|
| jogos_raw | CSV | não | 19.092 bytes |
| jogos_curated_leicester | Parquet | sim (`year`, `month`) | 112 bytes |

A redução observada foi de 18.980 bytes, equivalente a aproximadamente **99,41%** do volume examinado na Raw.

### Consulta 2 — Desempenho em outubro de 2024

Na segunda consulta, analisei a quantidade de jogos, os gols marcados, os gols sofridos, o saldo de gols e os pontos conquistados em outubro de 2024. Na Raw, calculei esses indicadores diretamente a partir dos placares originais; na Curated, utilizei os campos já transformados e as partições `year = 2024` e `month = 10`.

| Tabela | Formato | Particionada? | Data scanned |
|---|---|---|---:|
| jogos_raw | CSV | não | 19.092 bytes |
| jogos_curated_leicester | Parquet | sim (`year`, `month`) | 278 bytes |

A redução observada foi de 18.814 bytes, equivalente a aproximadamente **98,54%**.

### Por que os números mudam?

Ao executar as consultas, percebi que o Athena examinou os mesmos 19.092 bytes nas duas consultas da Raw, mesmo quando alterei o mês e as informações solicitadas. Isso acontece porque o CSV guarda os dados por linhas, com os jogos de todos os clubes, e não possui partições por mês. O Athena precisa percorrer o arquivo para encontrar as partidas do Leicester e calcular os pontos.

Na Curated, entendi na prática duas vantagens do Parquet particionado:

- **Leitura colunar (column pruning):** os dados são armazenados por coluna. Na consulta de dezembro, preciso apenas somar a coluna `pontos`, sem ler os valores das outras colunas de dados.
- **Eliminação de partições (partition pruning):** ao informar `year = 2024` e `month = 12`, o Athena pode acessar somente a partição de dezembro, ignorando os arquivos dos outros meses. O mesmo ocorre com a partição de outubro quando utilizo `month = 10`.

Além disso, a Curated foi projetada para guardar somente as partidas do Leicester, utiliza compressão Snappy e já possui os pontos calculados. A consulta de outubro examina mais informações, como gols marcados e sofridos. Isso, junto com o volume e as características dos arquivos da partição, pode explicar a diferença entre os 112 e os 278 bytes medidos na Curated.

Ao realizar esse trabalho, compreendi que organizar os dados de acordo com a forma como serão consultados pode diminuir a quantidade de dados lidos. Em bases maiores, essa estratégia pode contribuir para a eficiência das consultas e a redução dos custos. A medição combina os efeitos de formato, compressão, seleção prévia do clube e particionamento, sem isolar cada fator. Também não representa diretamente o valor cobrado pelo Athena.


### Evidências das execuções

| Consulta | Data scanned (bytes) | Query execution ID |
|---|---:|---|
| Dezembro — Raw | 19092 | `bca4f4fd-cbb6-47ce-aa96-53e51e76610a` |
| Dezembro — Curated | 112 | `c73cf1af-7fac-4c35-97c7-bfdcd91c5b9c` |
| Outubro — Raw | 19092 | `327edc52-fd9a-4b38-ad60-356722ad0fd5` |
| Outubro — Curated | 278 | `703cf62a-ad8e-4e66-8101-24b630833789` |

Os quatro identificadores acima foram registrados no campo `athena_query_ids` do arquivo `entrega.json` preliminar, superando o mínimo de três IDs exigido. A medição de dezembro foi escolhida para os campos `bytes_csv` (19092) e `bytes_parquet_particionado` (112), mas esses valores e IDs devem ser atualizados após a correção da divergência e a repetição das consultas equivalentes. A matrícula e as oito respostas da temporada ainda precisam ser preenchidas com os dados reais.

## Limpeza

Após concluir as validações e preservar as evidências das consultas e os arquivos da entrega, realizarei a limpeza dos recursos utilizados para evitar cobranças desnecessárias na AWS.

Recursos previstos para revisão e remoção, quando exclusivos deste trabalho:

- Tabelas `futebol.jogos_raw`, `futebol.jogos_clean` e `futebol.jogos_curated_leicester`, além de eventuais tabelas temporárias.
- Banco de dados `futebol`.
- Arquivos e prefixos Raw, Clean e Curated no S3 e, se for exclusivo do trabalho, o bucket `gdbd-gbd-trabalho-final-745838911618-4291` após esvaziá-lo.
- Arquivos de resultados das consultas do Athena associados ao trabalho.
- Eventuais Glue Jobs ou Crawlers criados exclusivamente para a atividade, caso existam. As transformações descritas neste README utilizam CTAS no Athena.

# Checklist de limpeza e evidências

As capturas de tela abaixo foram inseridas diretamente neste arquivo. Marque os itens somente depois de confirmar que o estado atual dos recursos corresponde ao esperado. Algumas imagens registram etapas anteriores e são identificadas como tal.

- [ ] Tabelas `futebol.jogos_raw`, `futebol.jogos_clean` e `futebol.jogos_curated_leicester`, além de eventuais tabelas temporárias.

  **Antes da limpeza — tabelas listadas no Glue:**

  ![Tabelas do banco futebol no AWS Glue antes da limpeza](imagens/Banco-tabelasGlue.jpeg)

  **Verificação posterior — catálogo exibido sem recursos:**

  ![Catálogo do AWS Glue exibido sem recursos](imagens/Banco-tabelasGlue-removidas.jpeg)

- [ ] Banco de dados `futebol`.

  **Evidência disponível — catálogo do AWS Glue exibido sem recursos.** A imagem não mostra explicitamente o banco `futebol`; confirme no console que ele foi removido.

  ![Catálogo do AWS Glue exibido sem recursos](imagens/removidoBanco-tabelas.jpeg)

- [ ] Arquivos e prefixos Raw, Clean e Curated no S3. Se o bucket `gdbd-gbd-trabalho-final-745838911618-4291` for exclusivo do trabalho, esvazie-o antes de removê-lo.

  **Bucket do trabalho listado antes da limpeza:**

  ![Bucket GDBD listado no Amazon S3 antes da limpeza](imagens/bucketCriado.jpeg)

  **Bucket do trabalho esvaziado:**

  ![Confirmação de que o bucket do trabalho foi esvaziado](imagens/bucketEsvaziado.jpeg)

  **Bucket do trabalho removido:**

  ![Lista do S3 sem buckets após a remoção](imagens/bucketExcluido.jpeg)



- [ ] Athena depois de remover as banco e tabelas associados ao trabalho.
![alt text](image.png)

  **Histórico das consultas — esta imagem comprova as execuções, não a remoção dos resultados:**

  ![Histórico de consultas recentes no Amazon Athena](imagens/resultadoAthenas.jpeg)

- [ ] Eventuais Glue Jobs ou Crawlers criados exclusivamente para a atividade. As transformações descritas no README utilizam CTAS no Athena.

 


# Processo GDBD — Construção do Data Lake da Premier League 2024/2025

## Informações gerais

| Item | Valor |
|---|---|
| Instituição | CESAR School |
| Disciplina | Gerenciamento de Dados para Big Data (GDBD) |
| Matrícula | `2025000430` |
| Clube | **Leicester City FC** |
| Bucket | `gdbd-gbd-trabalho-final-745838911618-4291` |
| Região | `us-east-1` |
| Banco de dados | `futebol` |

## Sumário

1. [Configuração do bucket](#1-configuração-do-bucket)
2. [Camada Raw](#2-camada-raw)
3. [Criação do banco de dados](#3-criação-do-banco-de-dados)
4. [Camada Clean](#4-camada-clean)
5. [Camada Curated](#5-camada-curated)

---

## 1. Configuração do bucket

Acesse o [AWS Console](https://console.aws.amazon.com/).

### 1.1 Definir o nome do bucket

```bash
export BUCKET="gdbd-gbd-trabalho-final-745838911618-$RANDOM"
export REGION="us-east-1"
echo "$BUCKET"
```

> Anote o nome exibido no terminal. Ele será utilizado nos próximos passos.

**Bucket criado neste trabalho:**

```text
gdbd-gbd-trabalho-final-745838911618-4291
```

### 1.2 Criar o bucket

```bash
aws s3 mb "s3://gdbd-gbd-trabalho-final-745838911618-4291" --region "us-east-1"
```

---

## 2. Camada Raw

A camada Raw contém os dados originais das 380 partidas da temporada. O CSV foi gerado a partir do JSON disponibilizado no repositório dos dados.

### 2.1 Gerar o arquivo CSV

```bash
curl -s https://raw.githubusercontent.com/obernardocosta/data/main/football/premier-league/2024-25/en.1.json \
  | python3 -c "
import json,sys,csv
dados=json.load(sys.stdin)
w=csv.writer(sys.stdout)
w.writerow(['data','mandante','visitante','gols_mandante','gols_visitante'])
for m in dados['matches']:
    ft=(m.get('score') or {}).get('ft') or [None,None]
    w.writerow([m.get('date'),m.get('team1'),m.get('team2'),ft[0],ft[1]])
" > jogos.csv
```

### 2.2 Conferir e enviar o CSV

```bash
head -3 jogos.csv

aws s3 cp jogos.csv \
  "s3://gdbd-gbd-trabalho-final-745838911618-4291/jogos/jogos.csv"
```

> Na etapa inicial, a tabela catalogada contempla somente as quatro primeiras colunas. A evolução do esquema adicionará `gols_visitante` posteriormente.

---

## 3. Criação do banco de dados

### 3.1 Criar o banco `futebol` no Glue

```bash
aws glue create-database --database-input '{"Name":"futebol"}'
```

### 3.2 Criar a tabela catalogada inicial

```bash
aws glue create-table --database-name futebol --table-input '{
  "Name": "jogos",
  "StorageDescriptor": {
    "Columns": [
      {"Name": "data", "Type": "string"},
      {"Name": "mandante", "Type": "string"},
      {"Name": "visitante", "Type": "string"},
      {"Name": "gols_mandante", "Type": "int"}
    ],
    "Location": "s3://gdbd-gbd-trabalho-final-745838911618-4291/jogos/",
    "InputFormat": "org.apache.hadoop.mapred.TextInputFormat",
    "OutputFormat": "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
    "SerdeInfo": {
      "SerializationLibrary": "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe",
      "Parameters": {"field.delim": ","}
    }
  },
  "Parameters": {
    "classification": "csv",
    "skip.header.line.count": "1"
  },
  "TableType": "EXTERNAL_TABLE"
}'
```

### 3.3 Conferir as colunas

```bash
aws glue get-table --database-name futebol --name jogos \
  --query 'Table.StorageDescriptor.Columns'
```

### 3.4 Acessar o Amazon Athena

[Abrir o editor de consultas do Athena](https://us-east-1.console.aws.amazon.com/athena/home?region=us-east-1#/query-editor)

---

## 4. Camada Clean

A camada Clean garante tipos corretos, padronização das colunas e remoção de registros inválidos.

### 4.1 Corrigir a estrutura da tabela Raw

Crie uma nova tabela chamada `futebol.jogos_raw`, preservando a tabela anterior.

```sql
CREATE EXTERNAL TABLE futebol.jogos_raw (
    data STRING,
    mandante STRING,
    visitante STRING,
    gols_mandante STRING,
    gols_visitante STRING
)
ROW FORMAT SERDE
    'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES (
    'separatorChar' = ',',
    'quoteChar' = '"'
)
STORED AS TEXTFILE
LOCATION 's3://gdbd-gbd-trabalho-final-745838911618-4291/raw/'
TBLPROPERTIES (
    'skip.header.line.count' = '1',
    'classification' = 'csv'
);
```

### 4.2 Criar a tabela limpa

```sql
CREATE TABLE futebol.jogos_clean
WITH (
    format = 'PARQUET',
    external_location = 's3://gdbd-gbd-trabalho-final-745838911618-4291/jogos/clean/',
    write_compression = 'SNAPPY'
) AS
WITH dados_limpos AS (
    SELECT
        TRY_CAST(TRIM(data) AS DATE) AS data,
        TRIM(mandante) AS mandante,
        TRIM(visitante) AS visitante,
        TRY_CAST(TRIM(gols_mandante) AS INTEGER) AS gols_mandante,
        TRY_CAST(TRIM(gols_visitante) AS INTEGER) AS gols_visitante
    FROM futebol.jogos_raw
)
SELECT *
FROM dados_limpos
WHERE data IS NOT NULL
  AND gols_mandante IS NOT NULL
  AND gols_visitante IS NOT NULL
  AND gols_mandante >= 0
  AND gols_visitante >= 0
  AND mandante <> ''
  AND visitante <> '';
```

### 4.3 Transformações realizadas

A camada Clean foi implementada no Amazon Athena por meio de uma operação CTAS (Create Table As Select), tendo como origem `futebol.jogos_raw`.

- Conversão da coluna `data` para o tipo `DATE`.
- Conversão das colunas de gols para o tipo `INTEGER`.
- Exclusão de registros de partidas sem placar.
- Padronização dos nomes das colunas.
- Remoção de espaços desnecessários nos campos textuais.
- Tratamento de valores inválidos com `TRY_CAST`.
- Armazenamento em Apache Parquet com compressão Snappy.

A tabela `futebol.jogos_clean` é catalogada no AWS Glue Data Catalog e seus dados ficam armazenados no Amazon S3.

> O objetivo desta etapa é garantir qualidade, consistência e integridade dos dados utilizados na camada Curated.

---

## 5. Camada Curated

A camada Curated cria uma visão exclusiva do clube selecionado, com uma linha por partida disputada pelo Leicester City FC.

**Regra de identificação:**

| Situação | `casa` | `gols_pro` | `gols_contra` |
|---|---:|---:|---:|
| Leicester como mandante | `TRUE` | Gols do Leicester | Gols do adversário |
| Leicester como visitante | `FALSE` | Gols do Leicester | Gols do adversário |

### 5.1 Identificar o clube pelo arquivo de trabalho

```bash
git clone https://github.com/obernardocosta/big-data.git

python3 tools/trabalho/trabalho.py clube matricula
```

Resultado esperado:

```text
Leicester City FC
```

### 5.2 Criar a tabela Curated particionada

```sql
CREATE TABLE futebol.jogos_curated_leicester
WITH (
    format = 'PARQUET',
    write_compression = 'SNAPPY',
    external_location = 's3://gdbd-gbd-trabalho-final-745838911618-4291/jogos/curated/',
    partitioned_by = ARRAY['year', 'month']
) AS
WITH visao_clube AS (
    SELECT
        data,

        CASE
            WHEN mandante = 'Leicester City FC'
                THEN visitante
            ELSE mandante
        END AS adversario,

        CASE
            WHEN mandante = 'Leicester City FC'
                THEN TRUE
            ELSE FALSE
        END AS casa,

        CASE
            WHEN mandante = 'Leicester City FC'
                THEN gols_mandante
            ELSE gols_visitante
        END AS gols_pro,

        CASE
            WHEN mandante = 'Leicester City FC'
                THEN gols_visitante
            ELSE gols_mandante
        END AS gols_contra
    FROM futebol.jogos_clean
    WHERE mandante = 'Leicester City FC'
       OR visitante = 'Leicester City FC'
)
SELECT
    data,
    adversario,
    casa,
    gols_pro,
    gols_contra,

    CASE
        WHEN gols_pro > gols_contra THEN 3
        WHEN gols_pro = gols_contra THEN 1
        ELSE 0
    END AS pontos,

    YEAR(data) AS year,
    MONTH(data) AS month
FROM visao_clube;
```

### 5.3 Pontuação definida

| Resultado | Pontos |
|---|---:|
| Vitória | `3` |
| Empate | `1` |
| Derrota | `0` |

### 5.4 Estrutura final da tabela

| Coluna | Tipo | Descrição |
|---|---|---|
| `data` | `DATE` | Data da partida |
| `adversario` | `VARCHAR` | Clube adversário |
| `casa` | `BOOLEAN` | Indica se o Leicester foi mandante |
| `gols_pro` | `INTEGER` | Gols marcados pelo Leicester |
| `gols_contra` | `INTEGER` | Gols sofridos pelo Leicester |
| `pontos` | `INTEGER` | Pontos conquistados na partida |
| `year` | `INTEGER` | Ano da partida, usado como partição |
| `month` | `INTEGER` | Mês da partida, usado como partição |
