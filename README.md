# Calango Agro - pipeline climatico com Prefect

## Arquitetura

- `Coleta Climatica`: recebe a data de referencia, identifica os municipios unicos da
  carteira e cria uma task Prefect por municipio. Cada task consulta Open-Meteo e
  OpenWeatherMap. A execucao e feita pelo Prefect e nao por threads manuais.
- O resultado diario fica em `/app/audit/<AAAA-MM-DD>.json`, dentro de um volume
  Docker compartilhado pelos containers, permitida a leitura por qualquer worker.
- `Calculo de Indenizacoes`: funciona separadamente. So le o arquivo da data e
  calcula indemnizacoes, alertas e conferencia manual.
- Os pipelines nao se chamam diretamente. A Automation dispara o deployment da
  indenizacao somente quando a coleta termina em estado Completed.

## Subir o ambiente

1. Crie `.env` na raiz (este arquivo ja esta no `.gitignore`):

```dotenv
OPENWEATHER_API_KEY=sua-chave
```

2. Suba os servicos:

```bash
docker compose up -d --build
```

3. Abra o Prefect em `http://localhost:4200`.
4. Confirme que o work pool `calango-pool` esta com o worker Online.
5. O deployment `indenizacao-diaria` recebe um `DeploymentEventTrigger` que
   dispara a indenizacao somente quando uma run do deployment
   `coleta-diaria` entra em `Completed`.

O setup cria o Secret Block `openweather-api`. O valor da chave esta guardado no
Prefect, nunca no codigo ou no repositorio.

## Execucao manual

```bash
docker compose exec worker prefect deployment run 'Coleta Climatica/coleta-diaria'
docker compose exec worker prefect deployment run 'Calculo de Indenizacoes/indenizacao-diaria'
```

Para testar uma data, use o parametro `reference_date_text` nas runs.

## Estrutura

- `carteira.csv`: carteira fornecida, usada diretamente pelos flows.
- `flows.py`: tasks e flows Prefect.
- `deploy.py`: configuracao do Secret Block e deploy dos dois flows.
- `Dockerfile`: imagem dos workers com o codigo.
- `docker-compose.yml`: Prefect Server, Postgres, setup e worker.
- `audit/`: volume compartilhado montado em `/app/audit`.

## Decisoes sobre os problemas da situacao

- **Consultas lentas:** cada municipio vira uma task Prefect submetida pelo
  `.map()`, permitindo paralelismo no worker pool.
- **Falha em um municipio:** a task retorna erro estruturado e continua. O flow
  registra municipios falhos, suspeitos e a taxa de falha.
- **Falha sistemica:** mais de 20% dos municipios falhando muda o status para
  `failed` e encerra a coleta com erro, impedindo a Automation.
- **Notebook desligado:** a coleta vira deployment agendado no Prefect Server,
  independentemente da maquina do analista.
- **Estacao defeituosa:** diferenca acima de 3 C marca municipio suspeito e todas
  as apolices ficam em conferencia manual.
- **Auditoria:** dados climaticos e decisoes por apolice sao persistidos por data
  em JSON no volume compartilhado.
- **Chave exposta:** a chave fica em Secret Block. Chamadas HTTP tratam
  `raise_for_status()` sem registrar URL ou chave.

## Validacao local

```bash
python -m compileall -q flows.py deploy.py
docker compose config
```
