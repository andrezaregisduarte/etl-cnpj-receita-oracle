import os
import sys
import pathlib
import zipfile
import requests
import xml.etree.ElementTree as ET
import pandas as pd
import urllib3
import oracledb
import datetime
from urllib3.util import connection
from sqlalchemy import create_engine, text
from dotenv import load_dotenv
from concurrent.futures import ThreadPoolExecutor

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

# --- CONFIGURAÇÃO DE PARALELISMO ---
MAX_WORKERS = 4

# --- TRUQUE DO IP ---
_orig_create_connection = connection.create_connection
def patched_create_connection(address, *args, **kwargs):
    host, port = address
    if "arquivos.receitafederal.gov.br" in host or "arquivos.receitafederal.dados.gov.br" in host:
        return _orig_create_connection(("161.148.168.43", port), *args, **kwargs)
    return _orig_create_connection(address, *args, **kwargs)
connection.create_connection = patched_create_connection

# --- CORREÇÃO AMBIENTE ORACLE ---
os.environ["ORACLE_HOME"] = "/opt/oracle/product/19c/dbhome_1"
os.environ["LD_LIBRARY_PATH"] = "/opt/oracle/product/19c/dbhome_1/lib"

try:
    oracledb.init_oracle_client(lib_dir="/opt/oracle/product/19c/dbhome_1/lib")
    print("[✓] Oracle Thick Mode ativado.")
except Exception as e:
    print(f"[!] Erro crítico Thick Mode: {e}")
    sys.exit(1)

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
load_dotenv(dotenv_path=os.path.join(SCRIPT_DIR, '.env'))

output_files = "/dados/python/dados_cnpj/zip"
extracted_files = "/dados/python/dados_cnpj/extraidos"
os.makedirs(output_files, exist_ok=True)
os.makedirs(extracted_files, exist_ok=True)

ano_mes_atual = datetime.datetime.now().strftime("%Y-%m")
PASTA_ALVO = f"/{ano_mes_atual}"

DIC_COLUNAS = {
    "CNPJ_EMPRESAS": ["CNPJ_BASICO", "RAZAO_SOCIAL", "NATUREZA_JURIDICA", "QUALIFICACAO_RESPONSAVEL", "CAPITAL_SOCIAL", "PORTE_EMPRESA", "ENTE_FEDERATIVO_RESPONSAVEL"],
    "CNPJ_ESTABELECIMENTOS": ["CNPJ_BASICO", "CNPJ_ORDEM", "CNPJ_DV", "IDENTIFICADOR_MATRIZ_FILIAL", "NOME_FANTASIA", "SITUACAO_CADASTRAL", "DATA_SITUACAO_CADASTRAL", "MOTIVO_SITUACAO_CADASTRAL", "NOME_CIDADE_EXTERIOR", "PAIS", "DATA_INICIO_ATIVIDADE", "CNAE_FISCAL_PRINCIPAL", "CNAE_FISCAL_SECUNDARIA", "TIPO_LOGRADOURO", "LOGRADOURO", "NUMERO", "COMPLEMENTO", "BAIRRO", "CEP", "UF", "MUNICIPIO", "DDD_1", "TELEFONE_1", "DDD_2", "TELEFONE_2", "DDD_FAX", "FAX", "CORREIO_ELETRONICO", "SITUACAO_ESPECIAL", "DATA_SITUACAO_ESPECIAL"],
    "CNPJ_SOCIOS": ["CNPJ_BASICO", "IDENTIFICADOR_SOCIO", "NOME_SOCIO_RAZAO_SOCIAL", "CNPJ_CPF_SOCIO", "QUALIFICACAO_SOCIO", "DATA_ENTRADA_SOCIEDADE", "PAIS", "REPRESENTANTE_LEGAL", "NOME_REPRESENTANTE", "QUALIFICACAO_REPRESENTANTE_LEGAL", "FAIXA_ETARIA"],
    "CNPJ_SIMPLES": ["CNPJ_BASICO", "OPCAO_PELO_SIMPLES", "DATA_OPCAO_SIMPLES", "DATA_EXCLUSAO_SIMPLES", "OPCAO_PELO_MEI", "DATA_OPCAO_MEI", "DATA_EXCLUSAO_MEI"],
    "CNPJ_CNAES": ["CODIGO", "DESCRICAO"],
    "CNPJ_MOTIVOS": ["CODIGO", "DESCRICAO"],
    "CNPJ_MUNICIPIOS": ["CODIGO", "DESCRICAO"],
    "CNPJ_NATUREZAS": ["CODIGO", "DESCRICAO"],
    "CNPJ_PAISES": ["CODIGO", "DESCRICAO"],
    "CNPJ_QUALIFICACOES": ["CODIGO", "DESCRICAO"]
}

# --- CREDENCIAIS PROTEGIDAS (PUXANDO EXCLUSIVAMENTE DO .ENV) ---
db_user = os.getenv('DB_USER')
db_password = os.getenv('DB_PASSWORD')
db_host = os.getenv('DB_HOST', 'localhost')
db_port = os.getenv('DB_PORT', '1521')
db_service = os.getenv('DB_SERVICE')
TOKEN_COMPARTILHAMENTO = os.getenv('RFB_TOKEN')

if not all([db_user, db_password, db_service, TOKEN_COMPARTILHAMENTO]):
    print("[!] Erro: Variáveis de ambiente cruciais não foram detectadas no arquivo .env.")
    sys.exit(1)

db_url = f"oracle+oracledb://{db_user}:{db_password}@{db_host}:{db_port}/?service_name={db_service}"
engine = create_engine(db_url, pool_size=10, max_overflow=5) # Pool configurado para isolamento das threads

URL_WEBDAV = f"https://arquivos.receitafederal.gov.br/public.php/webdav{PASTA_ALVO}"
HEADERS = {"User-Agent": "Mozilla/5.0"}

# --- TRUNCATE INICIAL ---
print("[->] Limpando tabelas antigas para evitar duplicidade na carga paralela...")
with engine.connect() as conn:
    for tabela in DIC_COLUNAS.keys():
        try:
            conn.execute(text(f"TRUNCATE TABLE {tabela.lower()}"))
            conn.commit()
        except Exception:
            pass 

print("========================================")
print(f"Conectando via Rota Segura com {MAX_WORKERS} Workers ativos...")
print("========================================")

Files_Urls = {}
try:
    resposta = requests.request("PROPFIND", URL_WEBDAV, auth=(TOKEN_COMPARTILHAMENTO, ""), headers={"Depth": "1"}, timeout=30, verify=False)
    resposta.raise_for_status()
    root = ET.fromstring(resposta.text)
    namespaces = {'d': 'DAV:'}
    for response in root.findall('d:response', namespaces):
        href = response.find('d:href', namespaces).text
        nome_arquivo = href.split('/')[-1]
        if nome_arquivo.lower().endswith('.zip'):
            Files_Urls[nome_arquivo] = f"https://arquivos.receitafederal.gov.br/public.php/webdav{PASTA_ALVO}/{nome_arquivo}"
    print(f"[✓] Catálogo mapeado! Total de arquivos: {len(Files_Urls)}")
except Exception as e:
    print(f"[!] Erro ao varrer catálogo remoto: {e}")
    sys.exit(1)

def processar_arquivo(item):
    nome_arq, url_download = item
    file_name = os.path.join(output_files, nome_arq)
    print(f"[ Iniciado ] -> {nome_arq}")

    nome_arq_upper = nome_arq.upper()
    if "EMPRESA" in nome_arq_upper: nome_tabela = "CNPJ_EMPRESAS"
    elif "ESTABELE" in nome_arq_upper: nome_tabela = "CNPJ_ESTABELECIMENTOS"
    elif "SOCIO" in nome_arq_upper: nome_tabela = "CNPJ_SOCIOS"
    elif "SIMPLES" in nome_arq_upper: nome_tabela = "CNPJ_SIMPLES"
    elif "CNAE" in nome_arq_upper: nome_tabela = "CNPJ_CNAES"
    elif "MOTI" in nome_arq_upper: nome_tabela = "CNPJ_MOTIVOS"
    elif "MUNIC" in nome_arq_upper: nome_tabela = "CNPJ_MUNICIPIOS"
    elif "NATJU" in nome_arq_upper: nome_tabela = "CNPJ_NATUREZAS"
    elif "PAIS" in nome_arq_upper: nome_tabela = "CNPJ_PAISES"
    elif "QUAL" in nome_arq_upper: nome_tabela = "CNPJ_QUALIFICACOES"
    else: nome_tabela = "CNPJ_" + nome_arq.split('.')[0].upper()

    if not (os.path.exists(file_name) and os.path.getsize(file_name) > 0):
        try:
            with requests.get(url_download, stream=True, auth=(TOKEN_COMPARTILHAMENTO, ""), headers=HEADERS, timeout=60, verify=False) as r:
                r.raise_for_status()
                with open(file_name, 'wb') as file_zip:
                    for chunk in r.iter_content(chunk_size=1024*1024):
                        if chunk: file_zip.write(chunk)
            print(f"[ Download OK ] -> {nome_arq}")
        except Exception as e:
            print(f"[!] Falha download {nome_arq}: {e}")
            if os.path.exists(file_name): os.remove(file_name)
            return

    try:
        with zipfile.ZipFile(file_name, 'r') as zip_ref:
            zip_ref.extractall(extracted_files)
            arquivos_extraidos = zip_ref.namelist()
    except Exception as e:
        print(f"[!] Falha extração {nome_arq}: {e}")
        return

    for arq_txt in arquivos_extraidos:
        caminho_txt = os.path.join(extracted_files, arq_txt)
        colunas_mapeadas = DIC_COLUNAS.get(nome_tabela, None)
        try:
            # Abrindo conexão explícita e isolada para cada thread no banco
            with engine.connect() as conn:
                for chunk in pd.read_csv(caminho_txt, sep=';', encoding='latin1', header=None, names=colunas_mapeadas, dtype=str, chunksize=50000):
                    
                    # OTIMIZAÇÃO: Cria o CNPJ completo em memória eliminando a necessidade de UPDATE posterior
                    if nome_tabela == "CNPJ_ESTABELECIMENTOS" and "CNPJ_BASICO" in chunk.columns:
                        chunk['CNPJ'] = chunk['CNPJ_BASICO'].str.zfill(8) + chunk['CNPJ_ORDEM'].str.zfill(4) + chunk['CNPJ_DV'].str.zfill(2)
                    
                    chunk.to_sql(name=nome_tabela.lower(), con=conn, if_exists='append', index=False)
            
            print(f"[ Carga OK ] -> {arq_txt} injetado na tabela {nome_tabela}")
            os.remove(caminho_txt)
        except Exception as e:
            print(f"[!] Erro ao persistir dados de {arq_txt}: {e}")

if Files_Urls:
    lista_arquivos = sorted(Files_Urls.items())
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        executor.map(processar_arquivo, lista_arquivos)

print("\n========================================")
print("[✓] PROCESSO PARALELO FINALIZADO COM SUCESSO!")
print("========================================")
