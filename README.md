# ETL Automatizado da Base Pública de CNPJ (Receita Federal) com Python & Oracle

Este projeto automatiza o processo de extração, transformação e carga (ETL) dos dados públicos de CNPJ disponibilizados mensalmente pela Receita Federal do Brasil, inserindo-os diretamente em um banco de dados Oracle.

## 🚀 Arquitetura e Solução

Para lidar com o volume de dados (Gigabytes de arquivos compactados) e as limitações de infraestrutura, o script foi desenhado com as seguintes soluções técnicas:

- **Paralelismo com Multithreading:** Utilização de `ThreadPoolExecutor` para realizar downloads e processamentos simultâneos, otimizando o uso de vCPUs do servidor.
- **Leitura em Blocos (Chunksize):** Processamento dos arquivos de texto em lotes de 50.000 linhas via `Pandas`, evitando estouro de memória RAM (Out of Memory) no servidor.
- **Rota Segura & DNS Fixo:** Implementação de um patch em nível de socket (`urllib3.util.connection`) para fixar o IP de conexão do servidor WebDAV da Receita Federal, contornando instabilidades de DNS.
- **Integração Nativa Oracle:** Uso da biblioteca `oracledb` em Thick Mode com `SQLAlchemy` para garantir máxima performance de inserção de dados.

## 🛠️ Tecnologias Utilizadas

- **Linguagem:** Python 3
- **Bibliotecas Principais:** Pandas, SQLAlchemy, oracledb, requests, dotenv
- **Protocolo de Rede:** WebDAV (para mapeamento dinâmico dos arquivos do mês atual)
- **Banco de Dados:** Oracle Database (19c)
- **Ambiente:** Linux (RedHat/Oracle Linux)

---

## 🛠️ Status do Projeto: Prova de Conceito (POC)

> ⚠️ **Nota Importante:** Este repositório contém uma **Prova de Conceito (POC)** desenvolvida com o objetivo principal de validar a viabilidade técnica do pipeline de dados, a integração de rede (WebDAV/Receita Federal) e a carga paralela no banco Oracle. Como todo MVP, o foco inicial foi a entrega de valor rápida, deixando otimizações finas para a próxima janela de desenvolvimento.

### 📈 Débitos Técnicos & Oportunidades de Melhoria (Roadmap para Dev/Prod)

Embora o pipeline esteja 100% functional para testes, os seguintes pontos já foram mapeados e serão refinados na transição para o ambiente de Desenvolvimento e Produção:

1. **Tipagem Nativa de Dados:** Para acelerar a carga inicial da POC, os dados foram ingeridos temporariamente como formato de texto genérico. Na versão final, as colunas serão mapeadas estritamente com seus tipos nativos (`VARCHAR2`, `NUMBER`, `DATE`), permitindo a criação de índices B-Tree eficientes.
2. **Evolução da Estratégia de Carga (Incremental):** A substituição do comando de limpeza total (`TRUNCATE`) por uma arquitetura baseada em **Staging Area**. O pipeline passará a utilizar a instrução `MERGE` nativa do Oracle, garantindo atualizações incrementais mensais com *zero downtime* para o usuário final.
3. **Tratamento de Dados em Memória:** Migração de lógicas de manipulação (como a concatenação de chaves de CNPJ realizada em lote nesta POC) para processamento em memória via Pandas antes da persistência, aliviando o uso de CPU e I/O do servidor de banco de dados.
4. **Alinhamento com Arquitetura Mobile:** Revisão dos payloads finais e colunas selecionadas para exportação no formato **SQLite (.db)** local, garantindo que apenas dados estritamente necessários sejam enviados para os dispositivos móveis, otimizando o consumo de armazenamento do aplicativo.
