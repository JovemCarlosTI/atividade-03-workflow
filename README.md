# Calango Agro - pipeline climático com Prefect

## Arquitetura

O ambiente é composto por:

- **Postgres**: banco persistente do Prefect Server.
- **Prefect Server**: API e interface web; mantém o agendamento e a automação.
- **Setup**: espera a API ficar saudável, cria o work pool Docker se necessário,
  salva o Secret Block e registra os deployments.
- **Worker Docker**: busca runs no work pool `calango-docker-pool` e inicia um
  container por run usando a imagem `calango-prefect:latest`. O worker usa o
  socket do Docker do host para criar esses containers. A política
  `IfNotPresent` usa a imagem local construída pelo Compose sem tentar baixá-la
  do registry quando ela já está disponível.

O fluxo `Coleta Climatica` lê `carteira.csv` e consulta cada município uma vez.
As tasks de captura são mapeadas pelo Prefect para execução paralela. Para cada
município, a coleta consulta a chuva acumulada nos 30 dias anteriores e a
previsão de hoje até os próximos 6 dias no Open-Meteo, além da temperatura atual
no Open-Meteo e no OpenWeatherMap.

Os resultados da coleta são gravados em
`/app/audit/<AAAA-MM-DD>.json`. Se mais de 20% dos municípios falharem, o flow
grava o resultado e termina em estado Failed. Caso contrário, fica Completed.
Uma automação do Prefect inicia `Calculo de Indenizacoes` somente quando a
coleta termina em Completed. Esse segundo flow lê o arquivo da data, calcula
as indenizações, alertas e casos para conferência manual e grava as decisões no
mesmo JSON.

Para cada apólice sem falha de coleta ou município suspeito, a indenização é
`valor_segurado * fator` quando a chuva acumulada é menor que o limite. Um
alerta é criado quando a chuva fica entre o limite e 1,2 vezes o limite,
inclusive, e a previsão para os próximos sete dias é menor que 5 mm. Apólices de
municípios com falha ou suspeitos vão somente para conferência manual.

O diretório `/app/audit` usa o volume Docker `calango-audit`, compartilhado com
os containers das runs. Assim, coleta e indenização podem executar em containers
diferentes e ainda acessar os mesmos dados. O código dos flows e a carteira
estão dentro da imagem executada pelas runs.

As mensagens de execução são enviadas pelo logger do Prefect e ficam visíveis
nos logs de cada run na interface. Elas registram municípios suspeitos ou com
falha, os resultados de indenização e alerta e o caminho do arquivo de auditoria.
O JSON por data continua sendo o registro duradouro dos dados e das decisões.

## Como subir o ambiente

Requisitos: Docker com o plugin Docker Compose e acesso do worker ao socket
`/var/run/docker.sock`. Esse socket permite ao worker criar containers no host;
use essa configuração somente em um ambiente Docker confiável.

1. Na raiz do projeto, crie ou atualize `.env` com uma chave válida do
   OpenWeatherMap:

   ```dotenv
   OPENWEATHER_API_KEY=sua-chave
   ```

   `.env` está no `.gitignore`. A chave é usada pelo setup para criar o Secret
   Block `openweather-api`; não a coloque no código nem a compartilhe.

2. Construa as imagens e inicie os serviços:

   ```bash
   docker compose up -d --build
   ```

   O Compose aguarda Postgres e a API do Prefect ficarem saudáveis. O worker só
   inicia depois que o setup cria o Secret Block e os deployments com sucesso.

3. Confira os serviços e o worker:

   ```bash
   docker compose ps
   docker compose exec worker prefect work-pool ls
   docker compose exec worker prefect deployment ls
   ```

   O work pool `calango-docker-pool` deve ter um worker Online, e os deployments
   `coleta-diaria` e `indenizacao-diaria` devem estar listados.

4. Abra a interface em `http://localhost:4200`. O servidor escuta em `0.0.0.0`,
   mas a interface acessa a API por `http://localhost:4200/api`.

## Como executar

A coleta está agendada diariamente para as 06:00, no fuso horário
`America/Sao_Paulo`. Quando uma run da coleta termina com sucesso, a automação
dispara o deployment de indenização. Normalmente, basta deixar o Prefect Server
e o worker em execução.

As APIs usadas na coleta fornecem condições atuais e previsão. Por isso, uma
nova coleta só aceita a data atual; não é possível reconstruir temperaturas
atuais ou previsões de uma data passada. Para reprocessar uma data histórica,
use o JSON de auditoria que foi gravado naquele dia no flow de indenização.

Para iniciar a coleta manualmente para a data atual:

```bash
docker compose exec worker prefect deployment run 'Coleta Climatica/coleta-diaria'
```

A indenização será iniciada pela automação após a coleta completar. Para
executar manualmente a indenização de uma data que já tenha um arquivo de coleta
com status `success`:

```bash
docker compose exec worker prefect deployment run 'Calculo de Indenizacoes/indenizacao-diaria'
```

Para reprocessar manualmente um arquivo de coleta já gravado para uma data
específica, passe a mesma data como parâmetro da run de indenização:

```bash
docker compose exec worker prefect deployment run 'Calculo de Indenizacoes/indenizacao-diaria' \
  --params '{"reference_date_text":"2026-12-10"}'
```

Para consultar os resultados gravados, liste os arquivos ou leia o JSON dentro
do volume compartilhado:

```bash
docker compose exec worker ls -l /app/audit
docker compose exec worker cat /app/audit/AAAA-MM-DD.json
```

Substitua `AAAA-MM-DD` pela data da execução. `docker compose down` para os
serviços sem remover os volumes persistentes.

## Decisões para os problemas da situação

- **Consultas sequenciais não escalam para a próxima safra.**
  - **Decisão:** deduplicar os municípios da carteira e usar
    `capture_municipio.map()` do Prefect.
  - **Por que:** cada município é consultado uma vez, mesmo com várias
    apólices, e as tasks podem executar em paralelo no worker pool.
- **Uma falha de API interrompe a coleta inteira.**
  - **Decisão:** as tasks de captura têm retries; a coleta registra a falha por
    município e continua. Se mais de 20% falharem, o flow termina em Failed.
  - **Por que:** falhas pontuais não descartam os demais resultados; falhas
    sistêmicas impedem que a automação de indenização seja disparada.
- **O notebook desligado causa perda da coleta diária.**
  - **Decisão:** o agendamento fica no Prefect Server e o worker executa os
    deployments em Docker.
  - **Por que:** a coleta não depende de um script ou agendador no notebook do
    analista. Neste ambiente de laboratório, o host Docker que executa Server,
    Postgres e worker ainda precisa permanecer ligado.
- **Uma estação defeituosa pode levar a pagamento indevido.**
  - **Decisão:** comparar as temperaturas atuais das duas fontes; diferença
    acima de 3 °C marca o município como suspeito e envia suas apólices para
    conferência manual.
  - **Por que:** a divergência entre fontes sinaliza dados que não devem gerar
    pagamento automático. A verificação é um indicador de anomalia, não uma
    validação direta da chuva medida.
- **Não há prova dos dados usados em uma decisão contestada.**
  - **Decisão:** gravar coleta e decisões por data em JSON no volume Docker
    compartilhado.
  - **Por que:** o arquivo preserva os dados climáticos e a decisão por apólice,
    e pode ser lido por qualquer container que monte o volume.
- **A chave da API está exposta no código ou nos logs.**
  - **Decisão:** ler a chave de `.env` apenas no setup, salvá-la no Secret Block
    e carregar o bloco na task. Erros HTTP do OpenWeatherMap são relançados sem
    o contexto original.
  - **Por que:** a chave não precisa estar no código ou na imagem; suprimir o
    contexto evita registrar a URL da requisição, que pode conter a chave.

## Validação local

```bash
python -m compileall -q flows.py deploy.py
docker compose config -q
```
