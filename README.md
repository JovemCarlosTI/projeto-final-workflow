# E-commerce Medallion Pipeline

Airflow DAG que baixa o dataset público do Kaggle e processa transações em três
camadas. O CSV existente em `data/` serve como referência local; a execução da
DAG sempre baixa o arquivo ZIP da fonte Kaggle configurada no pipeline.

## Camadas

1. **Bronze**: `download_dataset` baixa o ZIP e `bronze_ingestion` extrai o CSV
   para `data/bronze/ecommerce_retail_transactions_raw.csv`, preservando os
   valores originais.
2. **Silver**: `silver_transformation` tipa e normaliza os campos, converte as
   datas para ISO, padroniza métodos de pagamento e países, preenche desconto
   ausente com zero, remove duplicatas exatas e descarta quantidades zero ou
   negativas. Saída: `data/silver/ecommerce_transactions_clean.csv`.
   As linhas descartadas são preservadas em
   `data/quarantine/ecommerce_transactions_quarantine.csv`, com o número da
   linha de origem e o motivo (`duplicate_exact` ou `non_positive_quantity`)
   para conferência manual.
3. **Gold**: `gold_aggregation` agrega por data, categoria, país e status. Conta
   pedidos em todos os status; unidades, receita bruta, desconto e receita
   líquida consideram somente pedidos `Delivered`. Avalia a média das notas
   disponíveis. Saída: `data/gold/ecommerce_sales_metrics.csv`.

Os arquivos de saída são substituídos atomicamente, com nomes determinísticos,
para que uma nova execução não acrescente linhas duplicadas. O DAG limita a uma
execução ativa por vez. Erros de download ou transformação falham a tarefa e
acionam até duas tentativas adicionais.

## Executar com Docker Compose

Requer Docker e Docker Compose. No Linux/WSL, execute a partir desta pasta:

```bash
# APENAS SE NÂO TIVER .env
cp .env.example .env

# Edite .env e defina uma senha forte antes de iniciar os serviços.

sed -i "s/^AIRFLOW_UID=.*/AIRFLOW_UID=$(id -u)/" .env
docker compose up --build -d
```

O usuário e a senha iniciais vêm de `_AIRFLOW_WWW_USER_USERNAME` e
`_AIRFLOW_WWW_USER_PASSWORD` no arquivo `.env` (o nome de usuário padrão é
`admin`). O Compose aplica a migração do banco e cria a conta na inicialização.
O arquivo `.env` é ignorado pelo Git; não compartilhe nem versione a senha.
Antes de iniciar o modo Standalone, o Compose remove um arquivo PID antigo do
webserver, evitando conflito quando o volume persistente é reutilizado.

O Airflow fica disponível em <http://localhost:8080>. Se o volume persistente
`airflow-home` já contiver uma conta, alterar as variáveis não redefine a senha
existente; redefina-a com o comando `airflow users reset-password` dentro do
container. Ative `ecommerce_medallion_pipeline` na UI para iniciar o
agendamento diário ou use **Trigger DAG** para uma execução imediata.

Os logs e o banco de metadados do Airflow ficam no volume `airflow-home`; as
camadas de dados persistem nos diretórios `data/bronze`, `data/silver` e
`data/gold` do projeto. Para parar o serviço, execute
`docker compose down` (isso preserva os volumes).

## Testes locais das transformações

As transformações usam apenas a biblioteca padrão do Python:

```bash
PYTHONPATH=dags python3 -m unittest discover -s tests -v
```
