
\section{Estudo de Caso: Dados do telescópio Legacy Survey of Space and Time (LSST)}

O Legacy Survey of Space and Time (LSST) é um levantamento astronômico realizado pelo Observatório Vera C. Rubin, localizado no Chile. O projeto tem como objetivo registrar toda a região do céu à qual tem acesso durante 10 anos, a fim de capturar dados para análise dos objetos observados e suas variações \cite{rubin_lsst}.

Neste trabalho, os dados associados ao LSST são utilizados como estudo de caso para a aplicação da arquitetura proposta. 

\subsection{Projeto da Arquitetura e Seleção de Ferramentas}

A arquitetura abaixo organiza todo o fluxo de dados desde a sua extração do banco de origem até a sua disponibilização para consulta e visualização. Os critérios gerais para seleção das ferramentas foram: ter código aberto; poder ser executada na infraestrutura da Universidade Federal Fluminense, sem depender de serviços externos pagos; e ter documentação e comunidade ativa.

\subsubsection{Fonte de Dados}
\label{sec:fonte}

Durante o desenvolvimento, foi utilizado um arquivo SQL com o esquema e uma amostra de registros do banco original, disponibilizado pela doutoranda Camila da Universidade Federal Fluminense. 

% TODO: preciso completar com a descrição dos dados

\subsubsection{Ingestão}

A ingestão é feita por meio da conexão direta com o banco de dados de origem, em \textit{batches} diários com as dados disponíveis até o dia anterior, uma vez que o objetivo não exige atualização em tempo real. As tabelas que possuem coluna de data são extraídas de forma incremental, já as tabelas sem data são copiadas por inteiro a cada execução.

As rotinas são escritas em \textit{Python}, já que linguagem possui bibliotecas de conexão para todos os componentes e é a mais utilizada pela comunidade de engenharia de dados.

\subsubsection{Processamento}

O processamento é executado inicialmente em uma única máquina, com a biblioteca \textit{Polars}, durante a etapa de desenvolvimento. Essa biblioteca manipula \textit{DataFrames} em memória com organização colunas, usa todos os núcelos do processador, lê e grava arquivos Parquet diretamente.
Para o volume atual de dados, uma máquina é suficiente para o processamento e evita o custo da execução distribuída. Considerando a possibilidade de distribuir o processamento, esse módulo foi desenvolvido de forma adaptável, chamando uma interface com as operações necessárias.

\subsubsection{Armazenamento}

O armazenamento segue o modelo \textit{Data Lakehouse} \cite{armbrust2021lakehouse} e é dividido entre um armazenamento de objetos, que guarda os arquivos de todas as etapas do fluxo, e um banco de dados analítico, que mantém os dados prontos para consulta. 

O armazenamento de objetos é feito no \textit{MinIO}, que oferece a mesma  interface do Amazon S3, padrão de mercado para esse tipo de serviço, e pode ser instalado no servidor da universidade. Os arquivos são armazenados no formato \textit{Parquet} e organizados segundo a \textit{Arquitetura Medalhão}, com os \textit{buckets} bronze, silver e gold, de acordo com a descrição na seção 2.2.2. Dentro de cada \textit{bucket}, os arquivos de cada tabela são separados por dia, o que permite reprocessar apenas um dia quando necessário.

% TODO: adicionar mais detalhes sobre o enriquecimento da camada GOLD

O banco analítico é o \textit{ClickHouse}, de código aberto e com armazenamento colunar, o que é adequado a consultas que leem poucos atributos de muitos registros e calculam agregações. Ele lê os arquivos \textit{Parquet} da camada \textit{Gold} diretamente do \textit{MinIO}. Suas tabelas também são particionadas por dia, e cada carga substitui a partição inteira numa única operação.

\subsubsection{Orquestração}

A execução das etapas é coordenada pelo \textit{Dagster}, responsável por organizar as dependências entre as rotinas, permitir o acompanhamento das execuções e apoiar a observabilidade do fluxo.

% TODO: Adicionar mais detalhes sobre os jobs

\subsubsection{Contratos de Dados e Qualidade}

Cada conjunto de dados possui uma contrato em YAML, mantino no diretório \texttt{contracts/} do repositório do projeto. 

\subsubsection{Hospedagem e Versionamento}

O repositório é hospedado no \textit{GitHub}. Diferentemente das demais ferramentas, o GitHub é uma plataforma proprietária, escolhida por ser gratuita para projetos acadêmicos e amplamente conhecida. O controle de versão é feito pelo \textit{Git}, de código aberto. Alterações no código ou nos contratos são propostas por \textit{pull requests}, o que permite que outros desenvolvedores revisem a mudança antes de ela entrar em vigor e mantém o histórico de cada alteração.

\subsubsection{Consumo}

Ao final do fluxo, os dados são disponibilizados no \textit{Metabase}, ferramenta de \textit{Business Intelligence (BI)} de código aberto acessada pelo navegador. Ele permite criar consultas tanto por uma interface visual, sem conhecimento de SQL, quanto diretamente em SQL, e reunir os resultados em gráficos e painéis.

\subsubsection{Implantação}

No projeto, o ambiente é executado a partir do arquivo \texttt{docker-compose.yml}, que define oito serviços, suas configurações e a ordem em que sobem:

\begin{itemize}
    \item \texttt{monetdb}: banco de origem simulado, carregado com o arquivo SQL descrito na Seção~\ref{sec:fonte}. Em produção, é substituído pela conexão com o banco real;
    \item \texttt{postgres}: banco PostgreSQL que guarda os dados internos do Dagster (histórico de execuções e agendamentos) e do Metabase (consultas e painéis), para que sobrevivam à recriação dos contêineres;
    \item \texttt{minio}: armazenamento de objetos com as camadas bronze, silver e gold;
    \item \texttt{minio-init}: serviço temporário que cria os três \textit{buckets} e encerra;
    \item \texttt{clickhouse}: banco analítico;
    \item \texttt{dagster-webserver}: interface web do Dagster;
    \item \texttt{dagster-daemon}: processo do Dagster que dispara os agendamentos e executa as rotinas;
    \item \texttt{metabase}: ferramenta de BI.
\end{itemize}

\subsection{Resultados}

\begin{figure}[H]
    \centering
    \includegraphics[width=1\linewidth]{images/result.png}
    \caption{Arquitetura proposta para o estudo de caso com dados do LSST. Reascunho)}
    \label{fig:placeholder}
\end{figure}

A arquitetura é composta pelos seguintes serviços:

\begin{itemize}
    \item \textbf{MonetDB}: banco de origem, carregado com a base de proveniência;
    \item \textbf{MinIO}: armazenamento de objetos compatível com S3, com um \textit{bucket} para cada camada do \textit{lakehouse} (\textit{bronze}, \textit{silver} e \textit{gold}), em que os dados ficam em formato Parquet;
    \item \textbf{Dagster}: orquestrador responsável pela execução, pelo agendamento e pelo histórico dos processos;
    \item \textbf{Polars}: biblioteca de processamento de \textit{DataFrames} usada nas transformações;
    \item \textbf{ClickHouse}: banco analítico colunar que serve a camada de consumo;
    \item \textbf{Metabase}: ferramenta de BI para construção de painéis sobre o ClickHouse.
\end{itemize}

\subsubsection{Organização do projeto}

O repositório separa a parte declarativa (contratos) do código que a interpreta, conforme a Figura abaixo:

\begin{figure}[H]
\centering
\footnotesize
\begin{verbatim}
data-lakehouse-lsst/
|-- contracts/
|   |-- monetdb/          # um contrato YAML por tabela de origem (47)
|   `-- gold/             # contratos das tabelas analíticas
|-- docker/               # imagens e scripts de inicialização
|   |-- dagster/
|   `-- monetdb/
|-- src/
|   |-- lsst_lakehouse/
|   |   |-- contracts.py      # leitura e validação dos contratos
|   |   |-- validation.py     # regras de qualidade de dados
|   |   |-- definitions.py    # registro de jobs e schedules no Dagster
|   |   |-- etl_factory/      # fábricas de ops, jobs e schedules
|   |   `-- gold/             # transformações silver -> gold
|   `-- resources/            # conexões: MonetDB, MinIO, ClickHouse
`-- docker-compose.yml
\end{verbatim}
\caption{Organização de pastas do projeto.}
\end{figure}

Com essa divisão, não é necessário criar nenhum processo específico para nenhuma tabela origem. O código lê os contratos e gera o processamento correspondente, como uma factory.

\subsubsection{Contratos de dados}

Cada tabela de origem é descrita por um contrato em YAML que declara de onde a tabela vem, como extraí-la, quando executá-la e quais colunas são esperadas, com tipo, nulidade, chave primária e chaves estrangeiras.

\begin{figure}[H]
\centering
\footnotesize
\begin{verbatim}
version: 1
name: task
description: Descrição das tarefas de cada transformação.
source:
  system: monetdb
  schema: sys
  table: task
extraction:
  mode: snapshot            # snapshot | incremental
schedule:
  cron: '30 2 * * *'
  timezone: America/Sao_Paulo
columns:
- name: id
  type: int
  nullable: false
  primary_key: true
- name: dt_id
  type: int
  nullable: false
  references: data_transformation.id
- name: status
  type: varchar
  nullable: true

\end{verbatim}
\caption{Exemplo de estrutura de um contrato de dados.}
\end{figure}

O campo \textit{extraction.mode} define a estratégia de extração. No modo \textit{incremental}, usado nas tabelas que possuem coluna de data/hora, os dados são particionados por dia. No modo \textit{snapshot}, usado nas demais, cada execução grava uma cópia completa da tabela.

Os contratos são validados quando o Dagster carrega o código: modo de extração desconhecido, tipo não suportado, coluna de tempo ausente ou expressão \textit{cron} inválida impedem o carregamento, com uma mensagem que indica o arquivo e o erro. Assim, incluir ou remover uma tabela do \textit{pipeline} se resume a criar ou apagar um arquivo YAML, sem alterar código.

% \subsubsection{Fluxo de processamento}

\subsubsection{Orquestração e agendamento}

Os 47 contratos de origem resultaram em 47 \textit{jobs} de ETL, todos gerados automaticamente e exibidos na interface do Dagster.

\begin{figure}[H]
    \centering
    \includegraphics[width=0.75\linewidth]{images/dagster.png}
    \caption{Lista de \textit{jobs} gerados a partir dos contratos, exibida na interface do Dagster.}
    \label{fig:placeholder}
\end{figure}

\begin{figure}[H]
    \centering
    \includegraphics[width=0.75\linewidth]{images/dagster-execution.png}
    \caption{Execução bem sucedida de um job no Dagster}
    \label{fig:dagster-exec}
\end{figure}

A Figura~\ref{fig:dagster-exec} mostra uma execução bem-sucedida de um \textit{job}, com as etapas de extração e de passagem para a \textit{silver}. Cada arquivo gravado registra uma materialização do \textit{asset} correspondente, com a data, o número de linhas e o caminho, o que permite acompanhar o histórico de cada tabela pela interface. Os arquivos resultantes ficam organizados no MinIO por camada, tabela e data de partição (Figura~\ref{fig:minio}).

\begin{figure}[H]
    \centering
    \includegraphics[width=0.75\linewidth]{images/miniio.png}
    \caption{Detalhes de um arquivo no MiniIO}
    \label{fig:minio}
\end{figure}

% TODO: print do Metabase/ClickHouse com a tabela execucao_tarefas

\section{Conclusão}

A abordagem orientada a contratos mostrou-se adequada à proposta: a adição de uma nova tabela ao \textit{lakehouse} exige apenas um arquivo YAML, e as regras de qualidade passam a valer automaticamente, sem código específico por tabela. A separação entre orquestração (Dagster), armazenamento (MinIO), processamento (Polars) e consumo (ClickHouse e Metabase) também permite substituir componentes isoladamente.


\section{Trabalhos Futuros}

Esse trabalho pode ser aprimorado por meio de estudos e implementações complementares. Como primeira possibilidade, propõe-se aprofundar os temas abordados no referencial teórico, ampliando e atualizando as discussões sobre os conceitos e as tecnologias relacionados à construção de ambientes de dados. Esse aprofundamento também deve contribuir para tornar o material mais claro e acessível a leitores com diferentes níveis de conhecimento técnico.

Outros temas para trabalhos futuros incluem o estudo de estratégias de recuperação de desastres \textit{disaster recovery}) no ambiente de dados, a investigação dos requisitos da Lei Geral de Proteção de Dados Pessoais (LGPD) no desenvolvimento do ambiente e a disponibilização de dados para as áreas de ciência de dados e machine learning, considerando suas necessidades.

No âmbito organizacional e operacional, trabalhos futuros podem examinar a composição de um time responsável pelo desenvolvimento e pela operação do ambiente. Também é pertinente aprofundar os processos de sustentação.

Por fim, pode-se investigar a utilização de bancos de grafos e sua aplicação em conjunto com técnicas de inteligência artificial.

\section{Declaração De Considerações Éticas}

Durante a elaboração deste trabalho, foram utilizadas ferramentas de inteligência artificial generativa por meio da plataforma ChatLLM Teams, da Abacus.AI. Os modelos utilizados foram: GPT-6.1 Terra, GPT-6.1 Sol, GPT-6 Luna, GPT-5.6 Luna, Claude Sonnet 5.5 Low Effort Thinking e Gemini 3.8 Flash.

As ferramentas foram empregadas nas etapas de planejamento e preparação do manuscrito, como apoio à organização das seções, à revisão e ao aprimoramento da redação.