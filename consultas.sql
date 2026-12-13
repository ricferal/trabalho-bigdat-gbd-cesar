-- Trabalho final GDBD: todas as consultas e DDLs usados, na ordem em que rodaram.
-- Comente cada bloco com a pergunta que ele responde.

-- 1) Camada curated: Parquet particionado (CTAS)
CREATE TABLE futebol.jogos_curated_leicester
WITH (
    format = 'PARQUET',
    partitioned_by = ARRAY['year', 'month'],
    external_location = 's3://gdbd-gbd-trabalho-final-745838911618-4291/jogos/curated/'
)
AS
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
    year,
    month
FROM futebol.jogos_clean
WHERE clube = 'Leicester City FC';

-- 2) Respostas: uma consulta para cada chave em respostas.* do entrega.json

-- jogos: Quantos jogos o Leicester disputou?
SELECT
    COUNT(*) AS jogos
FROM futebol.jogos_curated_leicester;

-- pontos: Quantos pontos o Leicester conquistou na temporada?
SELECT
    COALESCE(SUM(pontos), 0) AS pontos
FROM futebol.jogos_curated_leicester;

-- saldo_gols: Qual foi o saldo de gols do Leicester?
SELECT
    COALESCE(SUM(gols_pro - gols_contra), 0) AS saldo_gols
FROM futebol.jogos_curated_leicester;

-- pontos_casa: Quantos pontos o Leicester conquistou como mandante?
SELECT
    COALESCE(SUM(pontos), 0) AS pontos_casa
FROM futebol.jogos_curated_leicester
WHERE casa = TRUE;

-- pontos_fora: Quantos pontos o Leicester conquistou como visitante?
SELECT
    COALESCE(SUM(pontos), 0) AS pontos_fora
FROM futebol.jogos_curated_leicester
WHERE casa = FALSE;

-- maior_vitoria_saldo: Qual foi a maior diferença de gols em uma vitória?
SELECT
    COALESCE(MAX(gols_pro - gols_contra), 0) AS maior_vitoria_saldo
FROM futebol.jogos_curated_leicester
WHERE gols_pro > gols_contra;

-- Consulta complementar: adversário da maior vitória
SELECT
    data,
    adversario,
    casa,
    gols_pro,
    gols_contra,
    gols_pro - gols_contra AS diferenca_gols
FROM futebol.jogos_curated_leicester
WHERE gols_pro > gols_contra
ORDER BY diferenca_gols DESC, data ASC
LIMIT 1;

-- melhor_mes: Em qual mês o Leicester conquistou mais pontos?
SELECT
    DATE_FORMAT(CAST(data AS TIMESTAMP), '%Y-%m') AS melhor_mes
FROM futebol.jogos_curated_leicester
GROUP BY 1
ORDER BY SUM(pontos) DESC, melhor_mes ASC
LIMIT 1;

-- Visualização da pontuação mensal
SELECT
    year,
    month,
    COUNT(*) AS jogos,
    SUM(pontos) AS pontos_mes
FROM futebol.jogos_curated_leicester
GROUP BY year, month
ORDER BY year, month;

-- 3) maior_sequencia_invicta: use função de janela (OVER) para separar as derrotas
WITH jogos_ordenados AS (
    SELECT
        data,
        adversario,
        pontos,
        SUM(
            CASE
                WHEN pontos = 0 THEN 1
                ELSE 0
            END
        ) OVER (
            ORDER BY data
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS grupo
    FROM futebol.jogos_curated_leicester
),
sequencias AS (
    SELECT
        grupo,
        COUNT(*) AS jogos_invictos
    FROM jogos_ordenados
    WHERE pontos > 0
    GROUP BY grupo
)
SELECT
    COALESCE(MAX(jogos_invictos), 0) AS maior_sequencia_invicta
FROM sequencias;

