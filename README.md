# Calango Agro - pipeline climático com Prefect

## Arquitetura

O `docker-compose.yml` inicia os componentes abaixo na rede Docker
`calango-prefect`:

| Componente | Responsabilidade |
| --- | --- |
| **Postgres** | Persiste os metadados, estados das runs e configurações do Prefect Server. |
| **Prefect Server** | Expõe a API e a interface web em `http://localhost:4200`; mantém os deployments, o agendamento e os eventos da automação. |
| **Setup** | Aguarda o Server ficar saudável, cria ou verifica o work pool Docker, salva o Secret Block e registra os deployments. É um serviço de inicialização e termina após a configuração. |
| **Worker Docker** | Consulta o pool `calango-docker-pool` e usa o Docker do host para iniciar um container para cada flow run, com a imagem `calango-prefect:latest`. |

O worker monta `/var/run/docker.sock` para criar os containers das runs. Essa
permissão equivale a amplo acesso ao Docker do host; use a configuração somente
em um ambiente confiável. A política `IfNotPresent` permite usar a imagem local
construída pelo Compose sem baixá-la de um registry quando ela já existe.

### Fluxo de dados

1. O serviço `setup` lê `OPENWEATHER_API_KEY` do ambiente, grava a credencial no
   Secret Block `openweather-api` e registra os deployments. A chave não é
   incorporada à imagem.
2. O deployment `coleta-diaria` executa o flow `Coleta Climatica`. Ele lê
   `carteira.csv`, agrupa as apólices por município/coordenadas e usa
   `capture_municipio.map()` para despachar as capturas pelo Prefect. Para cada
   município, consulta no Open-Meteo a chuva acumulada nos 30 dias anteriores,
   a previsão de hoje até os próximos 6 dias e a temperatura atual; consulta
   também a temperatura atual no OpenWeatherMap.
3. O flow grava primeiro o resultado da coleta em
   `/app/audit/<AAAA-MM-DD>.json`. O arquivo inclui a data, o status, a taxa de
   falha e os dados por município. Se mais de 20% dos municípios falharem, a
   coleta termina como Failed; com até 20% de falhas, termina como Completed.
4. Uma automação de evento dispara `Calculo de Indenizacoes` somente quando a
   coleta termina como Completed. O deployment de indenização não tem
   agendamento próprio. O flow de indenização não é chamado diretamente pela
   coleta: ele localiza o JSON pela data, calcula as decisões e grava o campo
   `decisions` no mesmo arquivo. Assim, cada JSON diário reúne os dados
   coletados e as decisões; não é criado um segundo arquivo de indenização.

Para apólices de municípios coletados com sucesso e não suspeitos, a
indenização é `valor_segurado * fator` quando a chuva acumulada é menor que o
limite contratado. Há alerta quando a chuva fica entre o limite e 1,2 vezes o
limite, inclusive, e a previsão dos sete dias é menor que 5 mm. Apólices de
municípios com falha ou suspeitos são encaminhadas somente para conferência
manual.

O caminho `/app/audit` é respaldado pelo volume Docker nomeado `calango-audit`,
montado nos containers do worker e das runs. Portanto, ambos os flows acessam o
mesmo resultado mesmo quando executados em containers diferentes. Esse volume
guarda o histórico de auditoria separadamente do Postgres, que guarda o estado
operacional do Prefect. Os logs dos flows ficam disponíveis nos detalhes das
runs na interface; o JSON por data é o registro dos dados e das decisões. Há um
arquivo por data: uma nova coleta para o mesmo dia sobrescreve o arquivo
anterior.

Esta configuração de laboratório executa Server, banco e worker em um host
Docker: o host precisa permanecer ligado para o agendamento e as execuções
acontecerem. Para alta disponibilidade ou execução em mais de um host, seria
necessário usar serviços de orquestração, banco e armazenamento compartilhado
acessíveis pelos workers, em vez dos serviços e volumes locais deste Compose.

## Como subir o ambiente

Requisitos: Docker Engine com o plugin Docker Compose, acesso do worker ao
socket `/var/run/docker.sock` e conectividade com as APIs Open-Meteo e
OpenWeatherMap. O socket permite ao worker criar containers no host; use essa
configuração somente em um ambiente Docker confiável.

1. Na raiz do projeto, crie ou atualize `.env` com uma chave válida do
   OpenWeatherMap:

   ```dotenv
   OPENWEATHER_API_KEY=sua-chave
   ```

   `.env` está no `.gitignore`. O Compose passa a chave ao serviço `setup`, que
   cria/atualiza o Secret Block `openweather-api`; não coloque a chave no código
   ou no repositório.

2. Construa as imagens e inicie os serviços:

   ```bash
   docker compose up -d --build
   ```

   O Compose aguarda Postgres e a API do Prefect ficarem saudáveis. O worker só
   inicia depois que o setup cria o Secret Block e os deployments com sucesso.
   Se alterar a chave no `.env` depois da inicialização, atualize o bloco e os
   deployments executando `docker compose run --rm setup`.

3. Confira os serviços e o worker:

   ```bash
   docker compose ps
   docker compose exec worker prefect work-pool ls
   docker compose exec worker prefect deployment ls
   ```

   O work pool `calango-docker-pool` deve ter um worker Online, e os deployments
   `coleta-diaria` e `indenizacao-diaria` devem estar listados. O serviço
   `setup` pode aparecer como concluído; ele não é um processo contínuo.

4. Abra a interface em `http://localhost:4200`. O servidor escuta em `0.0.0.0`,
   mas a interface acessa a API por `http://localhost:4200/api`.

## Como executar

A coleta está agendada diariamente para as 06:00, no fuso horário
`America/Sao_Paulo`. O deployment de indenização não tem agenda: quando uma run
da coleta termina como Completed, a automação dispara esse deployment. Uma
coleta Failed — inclusive quando mais de 20% dos municípios falham — não
dispara o flow de indenização. Para a rotina agendada funcionar, deixe o
Prefect Server, o Postgres e o worker em execução.

As APIs usadas na coleta fornecem condições atuais e previsão. Por isso, uma
nova coleta só aceita a data atual; não é possível reconstruir temperaturas
atuais ou previsões de uma data passada. Para reprocessar uma data histórica,
use o JSON de auditoria já gravado naquele dia no flow de indenização. A
indenização valida que o arquivo existe, corresponde à data solicitada e tem
`collection_status` igual a `success`.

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

Para reprocessar manualmente um arquivo de coleta já gravado, passe a data
existente como parâmetro da run de indenização (substitua a data de exemplo):

```bash
docker compose exec worker prefect deployment run 'Calculo de Indenizacoes/indenizacao-diaria' \
  --params '{"reference_date_text":"AAAA-MM-DD"}'
```

Para consultar os resultados gravados, liste os arquivos ou leia o JSON dentro
do volume compartilhado:

```bash
docker compose exec worker ls -l /app/audit
docker compose exec worker cat /app/audit/AAAA-MM-DD.json
```

Substitua `AAAA-MM-DD` pela data da execução. `docker compose down` para os
serviços sem remover os volumes persistentes. Não use `docker compose down -v`
se quiser preservar o banco e os arquivos de auditoria.

## Decisões para os problemas da situação

| Problema da situação | Decisão tomada | Por que essa decisão |
| --- | --- | --- |
| **As consultas sequenciais não terminam a tempo quando a carteira crescer de 40 apólices/20 municípios para 400 municípios.** | Agrupar as linhas da carteira por município e coordenadas e mapear `capture_municipio` com `map()` do Prefect. | Cada município é consultado uma vez, mesmo que tenha várias apólices, e o Prefect pode executar as capturas em paralelo sem threads implementadas manualmente. |
| **Uma falha de API interrompe o script e impede a lista diária.** | As tasks de chamada às APIs têm 3 retries com intervalo de 10 segundos; erros finais são registrados por município e as demais capturas continuam. Gravar o resultado e terminar a coleta como Failed se mais de 20% dos municípios falharem. | Uma falha pontual não descarta os dados dos outros municípios; uma falha sistêmica é sinalizada e bloqueia a indenização automática. |
| **A coleta é perdida quando o notebook do analista fica desligado.** | Manter o agendamento no Prefect Server e as execuções nos workers Docker, sem depender de um script agendado no notebook. | O Server controla o horário e o worker busca as runs no pool. Neste Compose de laboratório, o host Docker ainda precisa ficar ligado; para remover esse ponto único de falha, os componentes e o armazenamento precisam ser implantados em infraestrutura distribuída/gerenciada. |
| **Uma estação defeituosa pode produzir dados que levem a pagamento indevido.** | Comparar a temperatura atual do Open-Meteo com a do OpenWeatherMap; uma diferença maior que 3 °C marca o município como suspeito. Suas apólices vão para conferência manual, sem indenização nem alerta automático. | A divergência entre fontes é um indicador de anomalia e evita automatizar decisões para dados inconsistentes. Ela não valida diretamente a chuva medida, por isso o caso é encaminhado a uma pessoa. |
| **Não há prova dos dados usados em uma decisão contestada.** | Gravar por data os dados de cada município e as decisões de cada apólice em `/app/audit/<AAAA-MM-DD>.json`, no volume compartilhado `calango-audit`. | O arquivo pode ser lido pelos diferentes containers e permite consultar os dados e critérios registrados para aquele dia. O Postgres guarda o estado do Prefect; o JSON é o registro de negócio/auditoria. |
| **A chave da API está no código e circula entre a equipe.** | Fornecer a chave ao serviço de setup via `.env` (ignorado pelo Git), salvar no Secret Block `openweather-api` e carregá-lo durante a captura. Relançar erros HTTP sem a mensagem original que contém a URL da requisição. | A credencial não precisa estar no código, na imagem nem nos logs. O Secret Block centraliza seu uso no Prefect e a remoção do contexto HTTP evita expor a chave que pode estar na URL. |

## Validação local

```bash
python3 -m compileall -q flows.py deploy.py
docker compose config -q
```
