#!/usr/bin/env python3
"""
Simulador de emissão de NF-e (modelo 55, layout 4.00 + grupos IBS/CBS/IS — reforma tributária).

Papel no projeto: é o "sistema de origem". Escreve XMLs numa pasta local (data/inbox); de lá os
lotes sobem para o Volume do Unity Catalog e todo o processamento acontece no Databricks.
Origem: github.com/engrodrigoa/datalabs (scripts/nfe/gen_nfe.py), adaptado sem dependência de Airflow.

lambda4 (projeto 4, ADR 0012): portado de github.com/engrodrigoa/databricks-nfe-lakehouse (gerador/gen_nfe.py) sem
reescrever; a formatação original foi mantida para o diff. Acréscimos, todos opcionais e sem mudar as notas geradas
(mesma seed => mesmas notas, mesmos bytes):
  * controle_lote.json v2: lista de arquivos (nome, bytes, sha256), soma de vNF, dhEmi mín/máx, versão do gerador
    (os campos originais continuam);
  * --cancel-rate: eventos de cancelamento (procEventoNFe, tpEvento 110111) de notas do lote, sorteados por um
    gerador aleatório separado (as notas não mudam);
  * --truth-dir: o gabarito vai para <truth-dir>/<lote>__<sha12 do controle>.csv, fora da pasta de entrega
    (o pipeline nunca lê o gabarito);
  * inbox padrão: $LANDING_URI/nfe/inbox/lote_<AAAAMMDDTHHMMSS> (gabarito em $LANDING_URI/nfe/truth);
  * --data-anomaly-rate: anomalias de dados para a quarentena do silver (chave/DV inválido, chave do protocolo
    divergente, cStat != 100, CNPJ do emitente inválido, mesma chave com outro conteúdo, evento sem nota), com sorteio
    próprio (padrão 0, e o --sujo não liga: as notas e as anomalias originais não mudam);
  * marco 3, cada opção com o seu sorteio (padrão 0, fora do --sujo; as notas do sorteio original não mudam):
    --fiscal-anomaly-rate  anomalias FISCAIS, uma por regra do catálogo do auditor (pipelines/nfe/rules/catalog.yml),
                           em rodízio, no item em que foram plantadas (coluna `item` do gabarito); cada uma dispara só a
                           sua regra (base, valores e totais recalculados como o ERP faria);
    --import-rate          notas EXTRAS de importação (CFOP 3102, idDest 3, fornecedor estrangeiro, DI, II na base);
    --return-rate          notas EXTRAS de devolução de uma nota limpa do próprio lote (itens espelhados), séries
                           próprias (890 importação, 891 devolução): a numeração do emitente não anda.

Realismo:
  * estrutura validada contra o XSD oficial (leiauteNFe_v4.00 + DFeTiposBasicos_v1.00) — opção --xsd
  * cadastro ESTÁVEL de contribuintes (mesmo --seed-cadastro => mesmas empresas em toda execução),
    volume concentrado (poucos emitentes respondem pela maior parte das notas)
  * alterações cadastrais datadas (razão social / endereço) -> alimentam a dimensão SCD2
  * perspectiva da SEFAZ-GO: emitente em GO, ou emitente de outra UF com destino GO
  * CNPJ alfanumérico (IN RFB 2.229/2024) para parte dos contribuintes, já aceito pelo XSD
  * 2026 = ano-teste: CBS 0,9% / IBS UF 0,1%; base IBS/CBS = vProd - ICMS - PIS - COFINS
  * escrita atômica (.tmp -> .xml): sensor nunca vê arquivo pela metade

Anomalias (somente as plausíveis em nota autorizada / no transporte):
  --defect-rate   inconsistência de negócio: total CBS ≠ Σ itens, vBC total ≠ Σ itens, cClassTrib×CST
  --dup-rate      reenvio: o mesmo XML chega de novo com outro nome de arquivo
  --corrupt-rate  arquivo truncado no transporte (XML malformado -> rejeitado na ingestão)

Dados 100% fictícios. Somente códigos públicos (IBGE, NCM, CFOP, CST) são reais.

Uso rápido (atalho):
  python gerador/gen_nfe.py 100                      # 100 notas em data/inbox
  python gerador/gen_nfe.py 100 --sujo               # + anomalias padrão (defeitos, reenvios, truncados)

Exemplos completos:
  python gerador/gen_nfe.py --inbox data/inbox --n 500
  python gerador/gen_nfe.py --inbox data/inbox --n 200 --lotes 10 --intervalo 30
  python gerador/gen_nfe.py --inbox data/inbox/lote_001 --n 2000 --data-ini 2026-01-01 --data-fim 2026-09-30 \\
         --defect-rate 0.02 --dup-rate 0.01 --corrupt-rate 0.005 --manifesto /tmp/manifesto.csv
"""
from __future__ import annotations

import argparse
import base64
import csv
import hashlib
import itertools
import json
import os
import random
import string
import time
import zlib
from dataclasses import dataclass, field, replace
from datetime import date, datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path
from urllib.parse import urlparse
import xml.etree.ElementTree as ET

NS = "http://www.portalfiscal.inf.br/nfe"
DS = "http://www.w3.org/2000/09/xmldsig#"
D = Decimal
P_IBSUF, P_IBSMUN, P_CBS = D("0.10"), D("0.00"), D("0.90")  # alíquotas-teste 2026

# ------------------------------------------------------------------------------ referências públicas
# UF -> (cUF IBGE, [(cMun IBGE, nome)])
UFS = {
    "GO": ("52", [("5208707", "Goiania"), ("5201405", "Aparecida de Goiania"), ("5201108", "Anapolis"),
                  ("5218805", "Rio Verde"), ("5205109", "Catalao"), ("5211909", "Jatai"),
                  ("5211503", "Itumbiara"), ("5209101", "Goiatuba"), ("5212501", "Luziania"),
                  ("5208004", "Formosa"), ("5204508", "Caldas Novas"), ("5213103", "Mineiros"),
                  ("5206206", "Cristalina"), ("5213806", "Morrinhos"), ("5220454", "Senador Canedo"),
                  ("5221403", "Trindade"), ("5209705", "Hidrolandia")]),
    "SP": ("35", [("3550308", "Sao Paulo"), ("3509502", "Campinas"), ("3543402", "Ribeirao Preto")]),
    "MG": ("31", [("3106200", "Belo Horizonte"), ("3170206", "Uberlandia"), ("3170107", "Uberaba")]),
    "MT": ("51", [("5103403", "Cuiaba"), ("5107602", "Rondonopolis")]),
    "MS": ("50", [("5002704", "Campo Grande")]),
    "DF": ("53", [("5300108", "Brasilia")]),
    "BA": ("29", [("2927408", "Salvador"), ("2919553", "Luis Eduardo Magalhaes")]),
    "PR": ("41", [("4106902", "Curitiba")]),
    "TO": ("17", [("1721000", "Palmas")]),
}
P_ICMS_INTERNA = {"GO": D("19"), "SP": D("18"), "MG": D("18"), "MT": D("17"), "MS": D("17"),
                  "DF": D("20"), "BA": D("20.5"), "PR": D("19.5"), "TO": D("20")}
SUL_SUDESTE = {"SP", "MG", "PR", "RJ", "RS", "SC"}


def p_icms_inter(uf_orig: str, uf_dest: str) -> D:
    """7% de S/SE (exceto ES) para N/NE/CO e ES; 12% nos demais casos (produto nacional)."""
    return D("7") if uf_orig in SUL_SUDESTE and uf_dest not in SUL_SUDESTE else D("12")


# segmento -> catálogo (xProd, NCM, uCom, faixa de preço, perfil fiscal IBS/CBS)
#   perfil: normal (CST 000) | agro_dif (CST 515, diferimento + redução) | agro_red (CST 200, redução 60%)
CATALOGO = {
    "agro_insumos": [
        ("FERTILIZANTE NPK 04-14-08 GRANULADO", "31052000", "TO", (1800, 3200), "agro_dif"),
        ("FERTILIZANTE MAP 11-52-00", "31054000", "TO", (2500, 4200), "agro_dif"),
        ("SUPERFOSFATO SIMPLES", "31031900", "TO", (1200, 2000), "agro_dif"),
        ("CLORETO DE POTASSIO 60%", "31042010", "TO", (2200, 3500), "agro_red"),
        ("HERBICIDA GLIFOSATO 480 - BD 20 L", "38089329", "BD20", (300, 650), "agro_red"),
        ("INSETICIDA PIRETROIDE - GL 5 L", "38086290", "GL5", (400, 950), "agro_red"),
        ("FUNGICIDA TRIAZOL - GL 5 L", "38089299", "GL5", (350, 900), "agro_red"),
        ("SEMENTE DE SOJA TRATADA - SC 40 KG", "12011000", "SC", (250, 480), "agro_red"),
    ],
    "atacado_alimentos": [
        ("ARROZ BENEFICIADO TIPO 1 5KG", "10063021", "FD", (90, 160), "normal"),
        ("FEIJAO CARIOCA TIPO 1 1KG", "07133399", "FD", (60, 140), "normal"),
        ("OLEO DE SOJA REFINADO 900ML", "15079011", "CX", (100, 190), "normal"),
        ("ACUCAR CRISTAL 5KG", "17019900", "FD", (80, 150), "normal"),
        ("CAFE TORRADO E MOIDO 500G", "09012100", "CX", (180, 420), "normal"),
    ],
    "bebidas": [
        ("REFRIGERANTE COLA 2L", "22021000", "PCT", (40, 70), "normal"),
        ("CERVEJA LATA 350ML", "22030000", "CX", (45, 90), "normal"),
        ("AGUA MINERAL SEM GAS 500ML", "22011000", "PCT", (10, 25), "normal"),
    ],
    "varejo_eletro": [
        ("FONE DE OUVIDO BLUETOOTH", "85183000", "UN", (40, 300), "normal"),
        ("CABO USB-C 1M", "85444200", "UN", (10, 60), "normal"),
        ("SMARTPHONE 128GB", "85171300", "UN", (900, 3500), "normal"),
        ("NOTEBOOK 14 POL", "84713012", "UN", (2200, 6500), "normal"),
        ("JOGO DE PANELAS ANTIADERENTE 5 PCS", "73239300", "CJ", (120, 450), "normal"),
        ("VARAL DE CHAO DOBRAVEL ACO", "73239900", "UN", (25, 180), "normal"),
    ],
}
SEGMENTO_PESO = {"agro_insumos": 35, "atacado_alimentos": 30, "bebidas": 15, "varejo_eletro": 20}
IS_NCM = {"22021000", "22030000"}  # sujeitos ao Imposto Seletivo (simulação --com-is)

NOMES_PJ = ["AGRO", "COMERCIAL", "DISTRIBUIDORA", "INDUSTRIA", "ATACADO", "CEREAIS", "INSUMOS", "SUPERMERCADO"]
SUFIXOS_PJ = ["ALFA", "BETA", "GAMA", "DELTA", "SIGMA", "OMEGA", "CERRADO", "PLANALTO", "HORIZONTE", "VALE",
              "ARAGUAIA", "PARANAIBA", "TOCANTINS", "PIRENEUS", "SERRA DOURADA"]
PRENOMES = ["ANA", "JOAO", "MARIA", "PEDRO", "LUCAS", "JULIA", "CARLOS", "FERNANDA", "PAULO", "BEATRIZ"]
SOBRENOMES = ["SILVA", "SOUZA", "OLIVEIRA", "PEREIRA", "COSTA", "ALMEIDA", "RIBEIRO", "MARTINS"]
LOGR = ["RUA", "AVENIDA", "RODOVIA", "ESTRADA", "ALAMEDA"]
BAIRROS = ["CENTRO", "SETOR INDUSTRIAL", "ZONA RURAL", "JARDIM AMERICA", "SETOR BUENO", "DISTRITO AGROINDUSTRIAL"]
SISTEMAS = ["ERP TESTE 1.0", "EMISSOR SIM 4.2", "SISTEMA XYZ 373.3", "SAP SIMULADO"]
ALNUM = string.digits + string.ascii_uppercase


# ------------------------------------------------------------------------------ utilidades
def q(x, casas=2) -> D:
    return D(x).quantize(D(1).scaleb(-casas), rounding=ROUND_HALF_UP)


def fmt(x, casas=2) -> str:
    return f"{q(x, casas):f}"


def _val(c: str) -> int:
    """Valor do caractere no cálculo do DV: ASCII - 48 (regra do CNPJ alfanumérico; dígitos inalterados)."""
    return ord(c) - 48


def dv_mod11(corpo: str, pesos_max: int = 9) -> str:
    """Módulo 11, pesos 2..pesos_max da direita p/ esquerda. Resto < 2 -> 0."""
    soma, p = 0, 2
    for ch in reversed(corpo):
        soma += _val(ch) * p
        p = 2 if p == pesos_max else p + 1
    r = soma % 11
    return "0" if r < 2 else str(11 - r)


def gera_cnpj(rng: random.Random, alfanumerico: bool = False) -> str:
    raiz = "".join(rng.choice(ALNUM if alfanumerico else string.digits) for _ in range(8))
    corpo = raiz + "0001"
    d1 = dv_mod11(corpo)
    return corpo + d1 + dv_mod11(corpo + d1)


def gera_cpf(rng: random.Random) -> str:
    n = [rng.randint(0, 9) for _ in range(9)]
    for _ in range(2):
        s = sum(a * b for a, b in zip(n, range(len(n) + 1, 1, -1)))
        n.append(0 if s % 11 < 2 else 11 - s % 11)
    return "".join(map(str, n))


def monta_chave(cuf: str, dt: datetime, cnpj: str, serie: int, nnf: int, cnf: str) -> str:
    c43 = f"{cuf}{dt:%y%m}{cnpj}55{serie:03d}{nnf:09d}1{cnf}"
    return c43 + dv_mod11(c43)


def sub(parent, tag, text=None, ns=NS, **attrs):
    e = ET.SubElement(parent, f"{{{ns}}}{tag}", {k: str(v) for k, v in attrs.items()})
    if text is not None:
        e.text = str(text)
    return e


def subs(parent, pares):
    for t, v in pares:
        if v is not None:
            sub(parent, t, v)


# ------------------------------------------------------------------------------ cadastro estável
@dataclass(frozen=True)
class Participante:
    tipo: str            # CNPJ | CPF
    doc: str
    nome: str
    uf: str
    cmun: str
    xmun: str
    lgr: str
    nro: str
    bairro: str
    cep: str
    ie: str | None
    segmento: str | None = None
    cpais: str = "1058"      # lambda4: país do endereço (fornecedor estrangeiro da nota de importação)
    xpais: str = "BRASIL"


@dataclass
class Contribuinte:
    base: Participante
    peso: float
    mudanca_em: date | None = None            # data da alteração cadastral (SCD2)
    depois: Participante | None = None
    serie: int = 1
    prox_nnf: int = field(default=1)

    def em(self, d: date) -> Participante:
        return self.depois if self.mudanca_em and d >= self.mudanca_em else self.base


def _endereco(rng, uf):
    cmun, xmun = rng.choice(UFS[uf][1])
    return dict(uf=uf, cmun=cmun, xmun=xmun, lgr=f"{rng.choice(LOGR)} {rng.randint(1, 99)}",
                nro=rng.choice(["SN", "S/N", str(rng.randint(1, 3000))]), bairro=rng.choice(BAIRROS),
                cep=f"{rng.randint(10000000, 99999999)}")


def _pj(rng, uf, segmento=None, pct_alfa=0.0):
    nome = f"{rng.choice(NOMES_PJ)} {rng.choice(SUFIXOS_PJ)} {rng.choice(['LTDA', 'S.A.', 'LTDA', 'LTDA'])}"
    return Participante("CNPJ", gera_cnpj(rng, rng.random() < pct_alfa), nome, ie=str(rng.randint(10**8, 10**9 - 1)),
                        segmento=segmento, **_endereco(rng, uf))


def _pf(rng, uf, produtor_rural=False):
    nome = f"{rng.choice(PRENOMES)} {rng.choice(SOBRENOMES)} {rng.choice(SOBRENOMES)}"
    return Participante("CPF", gera_cpf(rng), nome, ie=str(rng.randint(10**8, 10**9 - 1)) if produtor_rural else None,
                        **_endereco(rng, uf))


class Cadastro:
    """Determinístico por seed: rodar o gerador várias vezes produz notas das MESMAS empresas."""

    def __init__(self, seed: int, n_emit: int, n_dest_pj: int, n_dest_pf: int, pct_alfa: float, pct_mudanca: float):
        # um gerador aleatório POR ENTIDADE: o contribuinte nº k é sempre o mesmo, mesmo que
        # outros parâmetros (quantidade, % alfanumérico) mudem entre execuções
        def r(papel: str, k: int) -> random.Random:
            return random.Random(f"{seed}-{papel}-{k}")

        ufs_fora = [u for u in UFS if u != "GO"]
        segs, pesos_seg = list(SEGMENTO_PESO), list(SEGMENTO_PESO.values())
        self.emitentes: list[Contribuinte] = []
        for rank in range(1, n_emit + 1):
            rng = r("emit", rank)
            uf = "GO" if rng.random() < 0.75 else rng.choice(ufs_fora)
            base = _pj(rng, uf, rng.choices(segs, weights=pesos_seg)[0], pct_alfa)
            c = Contribuinte(base, peso=1 / rank ** 1.1, serie=rng.choice([1, 1, 1, 2, 4]), prox_nnf=rng.randint(1, 50000))
            if rng.random() < pct_mudanca:   # alteração cadastral em algum dia de 2026
                c.mudanca_em = date(2026, 1, 1) + timedelta(days=rng.randint(30, 300))
                if rng.random() < 0.5:
                    c.depois = replace(base, nome=f"{base.nome.rsplit(' ', 1)[0]} {rng.choice(SUFIXOS_PJ)} LTDA")
                else:
                    c.depois = replace(base, **_endereco(rng, uf))
            self.emitentes.append(c)
        self.pesos_emit = [c.peso for c in self.emitentes]
        self.dest_pj = []
        for k in range(n_dest_pj):
            rng = r("dest_pj", k)
            self.dest_pj.append(_pj(rng, "GO" if rng.random() < 0.7 else rng.choice(ufs_fora), pct_alfa=pct_alfa))
        self.dest_pf = []
        for k in range(n_dest_pf):
            rng = r("dest_pf", k)
            self.dest_pf.append(_pf(rng, "GO" if rng.random() < 0.6 else rng.choice(ufs_fora),
                                    produtor_rural=rng.random() < 0.3))
        self.produtores = [p for p in self.dest_pf if p.ie]

    def emitente(self, rng) -> Contribuinte:
        return rng.choices(self.emitentes, weights=self.pesos_emit)[0]

    def destinatario(self, rng, emit: Participante) -> Participante:
        """Perspectiva SEFAZ-GO: se o emitente é de fora, o destinatário é de GO."""
        def ok(p):
            return p.doc != emit.doc and (emit.uf == "GO" or p.uf == "GO")
        if emit.segmento == "agro_insumos" and rng.random() < 0.6:
            pool = self.produtores
        elif emit.segmento == "varejo_eletro":
            pool = self.dest_pf
        else:
            pool = self.dest_pj
        for _ in range(50):
            p = rng.choice(pool)
            if ok(p):
                return p
        return next(p for p in self.dest_pj if ok(p))


# ------------------------------------------------------------------------------ nota
TIPOS = {  # natOp, tpNF, finNFe, CFOP (interno, interestadual)
    "venda":     ("VENDA DE MERCADORIA", "1", "1", ("5102", "6102")),
    "venda_ind": ("VENDA PRODUCAO DO ESTABELECIMENTO", "1", "1", ("5101", "6101")),
    "devolucao": ("DEVOLUCAO DE VENDA", "0", "4", ("1202", "2202")),
}
# lambda4, marco 3: tipos que o sorteio original nunca escolhe (notas extras, com gerador próprio: as notas não mudam)
TIPOS_EXTRA = {
    "importacao": ("COMPRA DE MERCADORIA DO EXTERIOR", "0", "1", ("3102", "3102")),
}


# lambda4, marco 3: anomalias FISCAIS (destino: achados do auditor, ADR 0013 §6). Uma por regra do catálogo
# (pipelines/nfe/rules/catalog.yml, `anomaly.label`), cada uma feita para disparar só a sua regra: os valores que
# dependem do campo alterado são recalculados como o ERP do emitente faria (base, valores, totais). Códigos tirados da
# RTC 1.7.3 (ref_rtc, 2026-12-06):
#   220001  CST 220, vigente só em 2026-01-01 e só na NF-e ABI       -> fora de vigência em qualquer outra data (A02)
#   000006  CST 000, vigente, só NFS-e, sem lista de NCM, sem redução  -> não permitido na NF-e (A04)
#   000003  CST 000, vigente, NF-e sim, Duimp não, sem lista de NCM    -> importação com código fora da Duimp (F01)
#   84249090  NCM fora da lista do 200038 (insumos agropecuários, redução de 60%) e de toda exceção (B01)
# B02 (item de anexo fora de vigência) não é plantável: a RTC 1.7.3 não tem item de anexo com vigência encerrada.
ITEM_DO_DEFEITO = {"cclasstrib_incoerente": 1}   # os defeitos de total são da nota (item vazio)
SEMENTE_FISCAL = 0xF15C_A1      # xor com a seed das notas: sorteio próprio, as notas não mudam
SEMENTE_IMPORTACAO = 0x1A90_27
SEMENTE_DEVOLUCAO = 0xDE70_1F
SERIE_IMPORTACAO, SERIE_DEVOLUCAO = 890, 891   # séries próprias: a numeração das notas do sorteio original não anda
NCM_FORA_DA_LISTA = "84249090"
DEFEITOS_ORIGINAIS = ("cclasstrib_incoerente", "tot_cbs_divergente", "vbc_ibscbs_divergente")   # --defect-rate
ROTULO_IMPORTACAO, ROTULO_DEVOLUCAO = "cfop_cst_incoerente", "devolucao_divergente"   # só em notas extras
ELEGIBILIDADE = {   # rótulo -> perfis do item que podem recebê-lo (None = qualquer)
    "cclasstrib_inexistente": None,
    "cclasstrib_fora_vigencia": {"normal"},
    "cclasstrib_nao_nfe": {"normal"},
    "grupo_cst_incoerente": {"agro_dif"},
    "ncm_fora_lista": {"agro_red"},
    "reducao_divergente": {"agro_red"},
    "aliquota_divergente": {"normal"},
    "aliquota_efetiva_divergente": {"agro_red"},
    "vbc_composicao_divergente": {"normal"},
    "valor_tributo_divergente": None,
    "vibs_soma_divergente": None,
    ROTULO_IMPORTACAO: {"normal"},
    ROTULO_DEVOLUCAO: {"agro_red", "agro_dif"},
}
# ordem do rodízio: todas as regras plantáveis aparecem a cada 16 notas sorteadas
ROTULOS_FISCAIS = ("cclasstrib_inexistente", "cclasstrib_fora_vigencia", "cclasstrib_incoerente", "cclasstrib_nao_nfe",
                   "grupo_cst_incoerente", "ncm_fora_lista", "reducao_divergente", "aliquota_divergente",
                   "aliquota_efetiva_divergente", "vbc_composicao_divergente", "valor_tributo_divergente",
                   "vibs_soma_divergente", "tot_cbs_divergente", "vbc_ibscbs_divergente", ROTULO_IMPORTACAO,
                   ROTULO_DEVOLUCAO)


def elegivel_fiscal(rotulo: str, perfil: str, tipo: str) -> bool:
    if rotulo == ROTULO_IMPORTACAO and tipo != "importacao":
        return False
    if rotulo == ROTULO_DEVOLUCAO and tipo != "devolucao":
        return False
    if rotulo not in (ROTULO_IMPORTACAO, ROTULO_DEVOLUCAO) and tipo not in ("venda", "venda_ind"):
        return False
    perfis = ELEGIBILIDADE[rotulo]
    return perfis is None or perfil in perfis


def mutacao_classificacao(rotulo: str, cst: str, cclass: str, pred_aliq, pdif):
    """CST, cClassTrib, redução e diferimento do item que leva a anomalia (os valores seguem o que for declarado)."""
    if rotulo == "cclasstrib_inexistente":
        cclass = f"{cst}099"                     # 000099 / 200099 / 515099: não existem na RTC
    elif rotulo == "cclasstrib_fora_vigencia":
        cst, cclass = "220", "220001"
    elif rotulo == "cclasstrib_nao_nfe":
        cclass = "000006"
    elif rotulo == ROTULO_IMPORTACAO:
        cclass = "000003"
    elif rotulo == "grupo_cst_incoerente":
        pdif = None                              # CST 515 sem o grupo de diferimento que ele exige
    elif rotulo == "reducao_divergente":
        pred_aliq = D(50)                        # a RTC dá 60% para o 200038
    return cst, cclass, pred_aliq, pdif


PAISES = [("1600", "CHINA"), ("2496", "ESTADOS UNIDOS"), ("0230", "ALEMANHA")]
NOMES_EXT = ["SHANDONG AGRO CHEMICAL CO LTD", "PACIFIC TRADING CORP", "RHEIN INDUSTRIE GMBH", "SHENZHEN TECH CO LTD",
             "GULF COAST FERTILIZERS INC"]
RECINTOS = [("PORTO DE SANTOS", "SP"), ("PORTO SECO CENTRO-OESTE ANAPOLIS", "GO"), ("PORTO DE PARANAGUA", "PR")]


def fornecedor_estrangeiro(rng: random.Random) -> Participante:
    cpais, xpais = rng.choice(PAISES)
    return Participante("idEstrangeiro", "".join(rng.choice(ALNUM) for _ in range(10)), rng.choice(NOMES_EXT),
                        uf="EX", cmun="9999999", xmun="EXTERIOR", lgr=f"NO {rng.randint(1, 999)} INDUSTRIAL ROAD",
                        nro=str(rng.randint(1, 9999)), bairro="EXTERIOR", cep=None, ie=None, cpais=cpais, xpais=xpais)


def nova_di(rng: random.Random, dt: datetime, dest: Participante) -> dict:
    """Declaração de importação da nota (uma por nota; cada item é uma adição)."""
    ddi = (dt - timedelta(days=rng.randint(3, 20))).date()
    local, uf = rng.choice(RECINTOS)
    return {"nDI": f"26BR{rng.randint(10**9, 10**10 - 1)}", "dDI": ddi.isoformat(), "xLocDesemb": local,
            "UFDesemb": uf, "dDesemb": (ddi + timedelta(days=rng.randint(1, 3))).isoformat(),
            "vAFRMM": fmt(D(rng.randint(200, 4000))), "cExportador": dest.doc, "cFabricante": dest.doc}


def declaracao_importacao(prod, di: dict, n_item: int) -> None:
    g = sub(prod, "DI")
    subs(g, [("nDI", di["nDI"]), ("dDI", di["dDI"]), ("xLocDesemb", di["xLocDesemb"]), ("UFDesemb", di["UFDesemb"]),
             ("dDesemb", di["dDesemb"]), ("tpViaTransp", "1"), ("vAFRMM", di["vAFRMM"]), ("tpIntermedio", "1"),
             ("cExportador", di["cExportador"])])
    subs(sub(g, "adi"), [("nAdicao", "1"), ("nSeqAdic", n_item), ("cFabricante", di["cFabricante"])])


def _endereco_xml(parent, tag, p: Participante):
    e = sub(parent, tag)
    subs(e, [("xLgr", p.lgr), ("nro", p.nro), ("xBairro", p.bairro), ("cMun", p.cmun), ("xMun", p.xmun),
             ("UF", p.uf), ("CEP", p.cep), ("cPais", p.cpais), ("xPais", p.xpais)])


def gerar_nota(rng: random.Random, cad: Cadastro, dt: datetime, args, defeito: str = "", *, tipo: str | None = None,
               fiscal: str | None = None, info: dict | None = None, emitente: Contribuinte | None = None,
               destinatario: Participante | None = None, ref: dict | None = None, serie: int | None = None):
    """Uma NF-e. lambda4 (marco 3): os parâmetros nomeados servem às notas extras (importação, devolução de nota do
    lote), cada uma com o seu gerador aleatório, e às anomalias fiscais; sem eles a nota é a do original, byte a byte.
      tipo          força o tipo (sem ele, o sorteio original)
      fiscal        rótulo de anomalia fiscal (ANOMALIAS_FISCAIS): aplicado ao primeiro item elegível
      info          dict de saída: itens gerados, item que levou a anomalia, contribuinte usado
      emitente, destinatario, ref   devolução de uma nota do lote: mesmo emitente e destinatário, itens espelhados
      serie         série própria das notas extras: a numeração do emitente (prox_nnf) não anda
    """
    info = {} if info is None else info
    contrib = emitente or cad.emitente(rng)
    if serie is not None:
        contrib = replace(contrib, serie=serie, prox_nnf=info.get("prox_nnf", contrib.prox_nnf))
    emit = contrib.em(dt.date())
    if destinatario is not None:
        dest = destinatario
    elif tipo == "importacao":
        dest = fornecedor_estrangeiro(rng)
    else:
        dest = cad.destinatario(rng, emit)
    if tipo is None:
        tipo = rng.choices(list(TIPOS), weights=[55, 30 if emit.segmento == "agro_insumos" else 5, 10])[0]
    natop, tpnf, finnfe, cfops = TIPOS.get(tipo) or TIPOS_EXTRA[tipo]
    importacao = tipo == "importacao"
    interestadual = emit.uf != dest.uf and not importacao
    consumidor_final = dest.tipo == "CPF" and not dest.ie
    perfil_dec = rng.choice([2, 4])        # emissores variam casas decimais de alíquota
    zero_curto = rng.random() < 0.2        # alguns escrevem "0" em vez de "0.00" nos totais

    contrib.prox_nnf += rng.randint(1, 3)
    info["prox_nnf"] = contrib.prox_nnf
    nnf = contrib.prox_nnf % 999_999_999 or 1
    cnf = f"{rng.randint(0, 99_999_999):08d}"
    cuf = UFS[emit.uf][0]
    chave = monta_chave(cuf, dt, emit.doc, contrib.serie, nnf, cnf)
    dh = dt.strftime("%Y-%m-%dT%H:%M:%S-03:00")

    nfe = ET.Element(f"{{{NS}}}NFe")
    inf = sub(nfe, "infNFe", Id=f"NFe{chave}", versao="4.00")

    ide = sub(inf, "ide")
    subs(ide, [("cUF", cuf), ("cNF", cnf), ("natOp", natop), ("mod", "55"), ("serie", contrib.serie), ("nNF", nnf),
               ("dhEmi", dh), ("dhSaiEnt", dh), ("tpNF", tpnf),
               ("idDest", "3" if importacao else "2" if interestadual else "1"),
               ("cMunFG", emit.cmun), ("tpImp", "1"), ("tpEmis", "1"), ("cDV", chave[-1]), ("tpAmb", "2"),
               ("finNFe", finnfe), ("indFinal", "1" if consumidor_final else "0"),
               ("indPres", "2" if emit.segmento == "varejo_eletro" else rng.choice(["1", "9"])),
               ("indIntermed", "0"), ("procEmi", "0"), ("verProc", rng.choice(SISTEMAS))])
    ref_chave = None
    if tipo == "devolucao" and ref is not None:      # lambda4: devolução de uma nota que existe no lote
        ref_chave = ref["chave"]
        sub(sub(ide, "NFref"), "refNFe", ref_chave)
    elif tipo == "devolucao":
        dt_ref = dt - timedelta(days=rng.randint(5, 60))
        ref_chave = monta_chave(cuf, dt_ref, emit.doc, contrib.serie, max(1, nnf - rng.randint(10, 500)),
                                f"{rng.randint(0, 99_999_999):08d}")
        sub(sub(ide, "NFref"), "refNFe", ref_chave)

    em = sub(inf, "emit")
    subs(em, [("CNPJ", emit.doc), ("xNome", emit.nome), ("xFant", emit.nome)])
    _endereco_xml(em, "enderEmit", emit)
    subs(em, [("IE", emit.ie), ("CRT", "3")])
    de = sub(inf, "dest")
    subs(de, [(dest.tipo, dest.doc), ("xNome", dest.nome)])
    _endereco_xml(de, "enderDest", dest)
    subs(de, [("indIEDest", "1" if dest.ie else "9"), ("IE", dest.ie)])

    cfop = cfops[1] if interestadual else cfops[0]
    tot = {k: D(0) for k in ["vBC", "vICMS", "vICMSDeson", "vProd", "vIPI", "vPIS", "vCOFINS", "vIS",
                             "vBCIBSCBS", "vIBSUF", "vIBSMun", "vCBS", "vDifUF", "vDifMun", "vDifCBS",
                             "vDevUF", "vDevMun", "vDevCBS", "vII", "vIBSItens"]}
    linhas = []
    catalogo = CATALOGO[emit.segmento]
    n_itens = len(ref["itens"]) if ref is not None else \
        rng.choices([1, 2, 3, 4, 5, 8, 15], weights=[35, 20, 15, 10, 10, 6, 4])[0]
    info["itens"], info["contrib"], info["dest"], info["tipo"] = [], contrib, dest, tipo
    rotulos = [fiscal] if isinstance(fiscal, str) else list(fiscal or [])
    di = nova_di(rng, dt, dest) if importacao else None
    for n in range(1, n_itens + 1):
        if ref is not None:                             # devolução: o item da nota original, mesma quantidade
            it = ref["itens"][n - 1]
            xprod, ncm, ucom, (lo, hi), perfil, qtd, vun = (it["xprod"], it["ncm"], it["ucom"], it["faixa"],
                                                            it["perfil"], it["qtd"], it["vun"])
        else:
            xprod, ncm, ucom, (lo, hi), perfil = rng.choice(catalogo)
            qtd = q(D(rng.uniform(1, 40)), 4) if ucom == "TO" else D(rng.randint(1, 60))
            vun = q(D(rng.uniform(lo, hi)), 10)
        info["itens"].append({"xprod": xprod, "ncm": ncm, "ucom": ucom, "faixa": (lo, hi), "perfil": perfil,
                              "qtd": qtd, "vun": vun})
        # lambda4: o primeiro item elegível leva a primeira anomalia fiscal pendente que lhe cabe (uma por nota)
        rotulo = None if "fiscal_item" in info else \
            next((r for r in rotulos if elegivel_fiscal(r, perfil, tipo)), None)
        alvo = rotulo is not None
        if alvo:
            fiscal = rotulo
            info["fiscal_item"], info["fiscal"] = n, rotulo
            if fiscal == "ncm_fora_lista":
                ncm = NCM_FORA_DA_LISTA
            elif fiscal == "devolucao_divergente":
                perfil = "normal"                       # devolvido com outra classificação que a da nota original
        vprod = q(qtd * vun)

        det = sub(inf, "det", nItem=n)
        p = sub(det, "prod")
        ean = "SEM GTIN" if perfil != "normal" else f"789{rng.randint(10**9, 10**10 - 1)}"
        subs(p, [("cProd", f"{zlib.crc32((emit.doc + xprod).encode()) % 99999:05d}"), ("cEAN", ean), ("xProd", xprod),
                 ("NCM", ncm), ("cBenef", "GO822018" if perfil != "normal" and emit.uf == "GO" else None),
                 ("CFOP", cfop), ("uCom", ucom), ("qCom", fmt(qtd, 4)), ("vUnCom", fmt(vun, 10)),
                 ("vProd", fmt(vprod)), ("cEANTrib", ean), ("uTrib", ucom), ("qTrib", fmt(qtd, 4)),
                 ("vUnTrib", fmt(vun, 10)), ("indTot", "1")])
        if importacao:
            declaracao_importacao(p, di, n)
        imp = sub(det, "imposto")

        # ICMS
        p_icms = p_icms_inter(emit.uf, dest.uf) if interestadual else P_ICMS_INTERNA[emit.uf]
        icms = sub(imp, "ICMS")
        vicms = vdeson = vbc_icms = D(0)
        if perfil == "agro_red" and rng.random() < 0.4:
            subs(sub(icms, "ICMS40"), [("orig", "0"), ("CST", "40")])
        elif perfil != "normal":
            pred = D(rng.choice(["78.95", "60.00", "30.00"]))
            vbc_icms = q(vprod * (1 - pred / 100))
            vicms = q(vbc_icms * p_icms / 100)
            vdeson = q(vprod * p_icms / 100) - vicms
            subs(sub(icms, "ICMS20"), [("orig", "0"), ("CST", "20"), ("modBC", "3"), ("pRedBC", fmt(pred, 4)),
                                       ("vBC", fmt(vbc_icms)), ("pICMS", fmt(p_icms, 4)), ("vICMS", fmt(vicms)),
                                       ("vICMSDeson", fmt(vdeson)), ("motDesICMS", "3"), ("indDeduzDeson", "0")])
        else:
            vbc_icms = vprod
            vicms = q(vbc_icms * p_icms / 100)
            subs(sub(icms, "ICMS00"), [("orig", "0"), ("CST", "00"), ("modBC", "3"), ("vBC", fmt(vbc_icms)),
                                       ("pICMS", fmt(p_icms, 4)), ("vICMS", fmt(vicms))])

        # IPI (só tributado para eletro; demais NT)
        ipi = sub(imp, "IPI")
        sub(ipi, "cEnq", "999")
        vipi = D(0)
        if emit.segmento == "varejo_eletro" and rng.random() < 0.4:
            vipi = q(vprod * D("0.065"))
            subs(sub(ipi, "IPITrib"), [("CST", "50" if tpnf == "1" else "00"), ("vBC", fmt(vprod)),
                                       ("pIPI", "6.5000"), ("vIPI", fmt(vipi))])
        else:
            sub(sub(ipi, "IPINT"), "CST", "53" if tpnf == "1" else "03")

        vii = D(0)
        if importacao:                                  # lambda4: imposto de importação (base = valor aduaneiro)
            vii = q(vprod * rng.choice([D("0"), D("0.08"), D("0.14"), D("0.18")]))
            subs(sub(imp, "II"), [("vBC", fmt(vprod)), ("vDespAdu", "0.00"), ("vII", fmt(vii)), ("vIOF", "0.00")])

        # PIS/COFINS (base sem ICMS)
        vpis = vcof = D(0)
        for trib, aliq in (("PIS", D("1.65")), ("COFINS", D("7.60"))):
            g = sub(imp, trib)
            if perfil != "normal":
                sub(sub(g, f"{trib}NT"), "CST", "06")
                continue
            vb = vprod - vicms
            v = q(vb * aliq / 100)
            subs(sub(g, f"{trib}Aliq" if tpnf == "1" else f"{trib}Outr"),
                 [("CST", "01" if tpnf == "1" else "98"), ("vBC", fmt(vb)), (f"p{trib}", fmt(aliq, 4)), (f"v{trib}", fmt(v))])
            if trib == "PIS":
                vpis = v
            else:
                vcof = v

        if interestadual and consumidor_final:  # DIFAL
            subs(sub(imp, "ICMSUFDest"),
                 [("vBCUFDest", fmt(vprod)), ("vBCFCPUFDest", fmt(vprod)), ("pFCPUFDest", "0.0000"),
                  ("pICMSUFDest", fmt(P_ICMS_INTERNA[dest.uf], 4)), ("pICMSInter", fmt(p_icms)),
                  ("pICMSInterPart", "100"), ("vFCPUFDest", "0.00"), ("vICMSUFDest", "0.00"), ("vICMSUFRemet", "0.00")])

        vis = D(0)
        if args.com_is and ncm in IS_NCM:
            vis = q(vprod * D("0.10"))
            subs(sub(imp, "IS"), [("CSTIS", "000"), ("cClassTribIS", "000001"), ("vBCIS", fmt(vprod)),
                                  ("pIS", fmt(10, 4)), ("vIS", fmt(vis))])

        # IBS / CBS
        # lambda4: + vII e + vIS (UB16-10; zero fora da importação e sem --com-is: as notas padrão não mudam)
        vbc = vprod + vii + vis - vicms - vpis - vcof
        if alvo and fiscal == "vbc_composicao_divergente":
            vbc = vprod + vii + vis - vicms              # esquece de excluir PIS e COFINS da base
        if perfil == "agro_dif":
            cst, cclass, pred_aliq, pdif = "515", "515001", D(60), D(100)
        elif perfil == "agro_red":
            cst, cclass, pred_aliq, pdif = "200", "200038", D(60), None
        else:
            cst, cclass, pred_aliq, pdif = "000", "000001", None, None
        if defeito == "cclasstrib_incoerente" and n == 1:
            cclass = {"000": "200038", "200": "000001", "515": "200038"}[cst]
        if alvo:
            cst, cclass, pred_aliq, pdif = mutacao_classificacao(fiscal, cst, cclass, pred_aliq, pdif)
        devol = tipo == "devolucao"

        ibs = sub(imp, "IBSCBS")
        subs(ibs, [("CST", cst), ("cClassTrib", cclass)])
        gi = sub(ibs, "gIBSCBS")
        sub(gi, "vBC", fmt(vbc))
        valores = {}
        for grp, tag_p, tag_v, aliq, suf in (("gIBSUF", "pIBSUF", "vIBSUF", P_IBSUF, "UF"),
                                             ("gIBSMun", "pIBSMun", "vIBSMun", P_IBSMUN, "Mun"),
                                             ("gCBS", "pCBS", "vCBS", P_CBS, "CBS")):
            if grp == "gCBS":
                vibs_item = valores["vIBSUF"] + valores["vIBSMun"]
                if alvo and fiscal == "vibs_soma_divergente":
                    vibs_item += D("0.05")                   # vIBS do item diferente de UF + município
                tot["vIBSItens"] += vibs_item
                sub(gi, "vIBS", fmt(vibs_item))
            g = sub(gi, grp)
            if alvo and fiscal == "aliquota_divergente" and grp == "gCBS":
                aliq = D("0.95")                         # alíquota da CBS fora da de referência (0,9 em 2026)
            sub(g, tag_p, fmt(aliq, perfil_dec))
            p_efet = q(aliq * (1 - pred_aliq / 100), 4) if pred_aliq is not None else aliq
            if alvo and fiscal == "aliquota_efetiva_divergente" and grp == "gCBS":
                p_efet += D("0.01")                      # alíquota efetiva declarada errada; valores calculados com ela
            bruto = q(vbc * p_efet / 100)
            valor, vdif, vdev = bruto, D(0), D(0)
            if pdif is not None:
                vdif = q(bruto * pdif / 100)
                valor = bruto - vdif
                subs(sub(g, "gDif"), [("pDif", fmt(pdif, perfil_dec)), ("vDif", fmt(vdif))])
            if devol and pdif is None and pred_aliq is not None:
                vdev, valor = bruto, D(0)
                sub(sub(g, "gDevTrib"), "vDevTrib", fmt(vdev))
            if pred_aliq is not None:
                subs(sub(g, "gRed"), [("pRedAliq", fmt(pred_aliq, perfil_dec)), ("pAliqEfet", fmt(p_efet, perfil_dec))])
            if alvo and fiscal == "valor_tributo_divergente" and grp == "gCBS":
                valor += D("0.37")                       # vCBS do item diferente de base x alíquota
            sub(g, tag_v, fmt(valor))
            valores[tag_v] = valor
            tot[f"vDif{suf}"] += vdif
            tot[f"vDev{suf}"] += vdev

        if devol:
            idv = sub(det, "impostoDevol")
            sub(idv, "pDevol", "100.00")
            sub(sub(idv, "IPI"), "vIPIDevol", "0.00")
        sub(det, "infAdProd", f"LOTE: {rng.randint(1000, 9999)}-{rng.randint(20, 26)} - FAB.: {dt:%d-%m-%Y}")
        if rng.random() < 0.7:
            sub(det, "vItem", fmt(vprod + vipi))

        for k, v in (("vBC", vbc_icms), ("vICMS", vicms), ("vICMSDeson", vdeson), ("vProd", vprod), ("vIPI", vipi),
                     ("vPIS", vpis), ("vCOFINS", vcof), ("vIS", vis), ("vBCIBSCBS", vbc), ("vIBSUF", valores["vIBSUF"]),
                     ("vIBSMun", valores["vIBSMun"]), ("vCBS", valores["vCBS"]), ("vII", vii)):
            tot[k] += v
        linhas.append((n, ncm, cst, cclass, vprod, vbc, valores["vCBS"]))

    vnf = tot["vProd"] + tot["vIPI"] + tot["vII"]
    if defeito == "tot_cbs_divergente":
        tot["vCBS"] += D("0.05")
    elif defeito == "vbc_ibscbs_divergente":
        tot["vBCIBSCBS"] += D("1.00")

    z = (lambda v: "0" if v == 0 else fmt(v)) if zero_curto else fmt
    total = sub(inf, "total")
    subs(sub(total, "ICMSTot"),
         [("vBC", fmt(tot["vBC"])), ("vICMS", fmt(tot["vICMS"])), ("vICMSDeson", fmt(tot["vICMSDeson"])),
          ("vFCP", "0.00"), ("vBCST", "0.00"), ("vST", "0.00"), ("vFCPST", "0.00"), ("vFCPSTRet", "0.00"),
          ("vProd", fmt(tot["vProd"])), ("vFrete", "0.00"), ("vSeg", "0.00"), ("vDesc", "0.00"), ("vII", fmt(tot["vII"])),
          ("vIPI", fmt(tot["vIPI"])), ("vIPIDevol", "0.00"), ("vPIS", fmt(tot["vPIS"])),
          ("vCOFINS", fmt(tot["vCOFINS"])), ("vOutro", "0.00"), ("vNF", fmt(vnf))])
    if args.com_is:
        sub(sub(total, "ISTot"), "vIS", fmt(tot["vIS"]))
    it = sub(total, "IBSCBSTot")
    sub(it, "vBCIBSCBS", fmt(tot["vBCIBSCBS"]))
    gibs = sub(it, "gIBS")
    for grp, suf, tag_v in (("gIBSUF", "UF", "vIBSUF"), ("gIBSMun", "Mun", "vIBSMun")):
        subs(sub(gibs, grp), [("vDif", z(tot[f"vDif{suf}"])), ("vDevTrib", z(tot[f"vDev{suf}"])), (tag_v, fmt(tot[tag_v]))])
    subs(gibs, [("vIBS", fmt(tot["vIBSItens"])), ("vCredPres", z(0)), ("vCredPresCondSus", z(0))])
    subs(sub(it, "gCBS"), [("vDif", z(tot["vDifCBS"])), ("vDevTrib", z(tot["vDevCBS"])), ("vCBS", fmt(tot["vCBS"])),
                           ("vCredPres", z(0)), ("vCredPresCondSus", z(0))])
    if rng.random() < 0.7:
        sub(total, "vNFTot", fmt(vnf))

    tr = sub(inf, "transp")
    mod_frete = rng.choice(["0", "1", "2", "9"])
    sub(tr, "modFrete", mod_frete)
    if mod_frete != "9":
        t = _pj(rng, rng.choice(list(UFS)))
        subs(sub(tr, "transporta"), [("CNPJ", t.doc), ("xNome", f"TRANSPORTES {rng.choice(SUFIXOS_PJ)} LTDA"),
                                     ("IE", t.ie), ("xEnder", f"{t.lgr}, {t.nro}"), ("xMun", t.xmun), ("UF", t.uf)])
        peso = fmt(rng.uniform(10, 30000), 3)
        subs(sub(tr, "vol"), [("qVol", rng.randint(1, 40)), ("esp", rng.choice(["GRANEL", "UND", "CX", "VOLUME"])),
                              ("pesoL", peso), ("pesoB", peso)])
    if tpnf == "1" and rng.random() < 0.7:
        cobr = sub(inf, "cobr")
        subs(sub(cobr, "fat"), [("nFat", f"{nnf}/1"), ("vOrig", fmt(vnf)), ("vDesc", "0.00"), ("vLiq", fmt(vnf))])
        n_dup = rng.choice([1, 1, 2, 3])
        parcelas = [q(vnf / n_dup)] * (n_dup - 1)
        parcelas.append(vnf - sum(parcelas))
        for k, vp in enumerate(parcelas, 1):
            subs(sub(cobr, "dup"), [("nDup", f"{k:03d}"), ("dVenc", f"{dt + timedelta(days=30 * k):%Y-%m-%d}"),
                                    ("vDup", fmt(vp))])
    dp = sub(sub(inf, "pag"), "detPag")
    if tipo == "devolucao":
        subs(dp, [("tPag", "90"), ("vPag", "0.00")])
    else:
        subs(dp, [("indPag", rng.choice(["0", "1"])), ("tPag", rng.choice(["01", "03", "15", "17"])), ("vPag", fmt(vnf))])
    cpl = "DOCUMENTO SINTETICO PARA TESTES - SEM VALOR FISCAL."
    if ref_chave:
        cpl += f" DEVOLUCAO REF. NF-E CHAVE {ref_chave}."
    sub(sub(inf, "infAdic"), "infCpl", cpl)
    subs(sub(inf, "infRespTec"), [("CNPJ", "11222333000181"), ("xContato", "RESPONSAVEL TECNICO TESTE"),
                                  ("email", "nfe@exemplo.invalid"), ("fone", "6230000000")])

    # assinatura com estrutura real e conteúdo aleatório (não verificável)
    b64 = lambda k: base64.b64encode(rng.randbytes(k)).decode()  # noqa: E731
    sig = sub(nfe, "Signature", ns=DS)
    si = sub(sig, "SignedInfo", ns=DS)
    sub(si, "CanonicalizationMethod", ns=DS, Algorithm="http://www.w3.org/TR/2001/REC-xml-c14n-20010315")
    sub(si, "SignatureMethod", ns=DS, Algorithm=f"{DS}rsa-sha1")
    ref = sub(si, "Reference", ns=DS, URI=f"#NFe{chave}")
    trs = sub(ref, "Transforms", ns=DS)
    sub(trs, "Transform", ns=DS, Algorithm=f"{DS}enveloped-signature")
    sub(trs, "Transform", ns=DS, Algorithm="http://www.w3.org/TR/2001/REC-xml-c14n-20010315")
    sub(ref, "DigestMethod", ns=DS, Algorithm=f"{DS}sha1")
    sub(ref, "DigestValue", b64(20), ns=DS)
    sub(sig, "SignatureValue", b64(256), ns=DS)
    sub(sub(sub(sig, "KeyInfo", ns=DS), "X509Data", ns=DS), "X509Certificate", b64(600), ns=DS)

    root = nfe
    if not args.sem_protocolo:  # nfeProc = NF-e + protocolo de autorização (formato de distribuição)
        root = ET.Element(f"{{{NS}}}nfeProc", versao="4.00")
        root.append(nfe)
        ip = sub(sub(root, "protNFe", versao="4.00"), "infProt")
        subs(ip, [("tpAmb", "2"), ("verAplic", "GO4.0"), ("chNFe", chave),
                  ("dhRecbto", (dt + timedelta(seconds=rng.randint(1, 30))).strftime("%Y-%m-%dT%H:%M:%S-03:00")),
                  ("nProt", f"1{cuf}{rng.randint(10**12, 10**13 - 1)}"), ("digVal", b64(20)),
                  ("cStat", "100"), ("xMotivo", "Autorizado o uso da NF-e")])
    return chave, root, nfe, linhas


def serializar(root) -> str:
    xml = ET.tostring(root, encoding="unicode")
    # Signature com xmlns default próprio (sem prefixo), como no XML real
    xml = (xml.replace(f' xmlns:ds="{DS}"', "").replace("<ds:Signature>", f'<Signature xmlns="{DS}">')
              .replace("<ds:", "<").replace("</ds:", "</"))
    return '<?xml version="1.0" encoding="UTF-8"?>' + xml


def escrever_atomico(destino: Path, conteudo: str) -> None:
    tmp = destino.with_suffix(".tmp")
    tmp.write_text(conteudo, encoding="utf-8")
    os.chmod(tmp, 0o644)   # legível pelo Postgres seja quem for o dono (host, container, CI)
    os.replace(tmp, destino)


# ------------------------------------------------------------------------------ lambda4: eventos e controle v2
CONTRATO_CONTROLE = 2
VERSAO_GERADOR = "lambda4-4"   # 3c: vIS na base do IBS/CBS com --com-is
SEMENTE_EVENTOS = 0x5EED_E7  # xor com a seed das notas: eventos têm o próprio sorteio, as notas não mudam


def _texto(no, caminho: str) -> str | None:
    e = no.find(caminho, {"n": NS})
    return e.text if e is not None else None


def gerar_cancelamento(rng: random.Random, root, chave: str, dt: datetime):
    """procEventoNFe de cancelamento (tpEvento 110111) da nota `root` (nfeProc), registrado em até 23 h."""
    n_prot = _texto(root, "n:protNFe/n:infProt/n:nProt")
    emit = root.find("n:NFe/n:infNFe/n:emit", {"n": NS})
    doc_tag = "CNPJ" if emit.find("n:CNPJ", {"n": NS}) is not None else "CPF"
    doc = _texto(emit, f"n:{doc_tag}")
    c_orgao = chave[:2]
    dh_evento = dt + timedelta(minutes=rng.randint(5, 23 * 60))
    dh_reg = dh_evento + timedelta(seconds=rng.randint(1, 30))
    b64 = lambda k: base64.b64encode(rng.randbytes(k)).decode()  # noqa: E731

    proc = ET.Element(f"{{{NS}}}procEventoNFe", versao="1.00")
    ev = sub(proc, "evento", versao="1.00")
    inf = sub(ev, "infEvento", Id=f"ID110111{chave}01")
    subs(inf, [("cOrgao", c_orgao), ("tpAmb", "2"), (doc_tag, doc), ("chNFe", chave),
               ("dhEvento", dh_evento.strftime("%Y-%m-%dT%H:%M:%S-03:00")), ("tpEvento", "110111"),
               ("nSeqEvento", "1"), ("verEvento", "1.00")])
    det = sub(inf, "detEvento", versao="1.00")
    subs(det, [("descEvento", "Cancelamento"), ("nProt", n_prot),
               ("xJust", rng.choice(["ERRO NA DIGITACAO DOS ITENS DA NOTA", "OPERACAO NAO REALIZADA PELO CLIENTE",
                                     "NOTA EMITIDA EM DUPLICIDADE PELO SISTEMA"]))])
    sig = sub(ev, "Signature", ns=DS)
    si = sub(sig, "SignedInfo", ns=DS)
    sub(si, "CanonicalizationMethod", ns=DS, Algorithm="http://www.w3.org/TR/2001/REC-xml-c14n-20010315")
    sub(si, "SignatureMethod", ns=DS, Algorithm=f"{DS}rsa-sha1")
    ref = sub(si, "Reference", ns=DS, URI=f"#ID110111{chave}01")
    trs = sub(ref, "Transforms", ns=DS)
    sub(trs, "Transform", ns=DS, Algorithm=f"{DS}enveloped-signature")
    sub(trs, "Transform", ns=DS, Algorithm="http://www.w3.org/TR/2001/REC-xml-c14n-20010315")
    sub(ref, "DigestMethod", ns=DS, Algorithm=f"{DS}sha1")
    sub(ref, "DigestValue", b64(20), ns=DS)
    sub(sig, "SignatureValue", b64(256), ns=DS)
    sub(sub(sub(sig, "KeyInfo", ns=DS), "X509Data", ns=DS), "X509Certificate", b64(600), ns=DS)
    ret = sub(sub(proc, "retEvento", versao="1.00"), "infEvento")
    subs(ret, [("tpAmb", "2"), ("verAplic", "GO4.0"), ("cOrgao", c_orgao), ("cStat", "135"),
               ("xMotivo", "Evento registrado e vinculado a NF-e"), ("chNFe", chave), ("tpEvento", "110111"),
               ("xEvento", "Cancelamento registrado"), ("nSeqEvento", "1"),
               ("dhRegEvento", dh_reg.strftime("%Y-%m-%dT%H:%M:%S-03:00")),
               ("nProt", f"1{c_orgao}{rng.randint(10**12, 10**13 - 1)}")])
    return proc


def sha256_arquivo(caminho: Path) -> str:
    return hashlib.sha256(caminho.read_bytes()).hexdigest()


# lambda4, marco 2: anomalias de DADOS (destino: quarentena do silver), separadas das anomalias de negócio do original
SEMENTE_DADOS = 0xDA7A_A0   # xor com a seed das notas: sorteio próprio, as notas não mudam
ANOMALIAS_DADOS = ("chave_invalida", "chave_divergente_protocolo", "nao_autorizada", "cnpj_emitente_invalido",
                   "chave_conflitante", "evento_sem_nota")


def _dv_errado(corpo: str) -> str:
    return str((int(dv_mod11(corpo)) + 1) % 10)


def _outra_chave(rng: random.Random, chave: str) -> str:
    """Chave válida da mesma emissão (mesmo emitente, série e número) com outro cNF: nunca chega no lote."""
    while True:
        c43 = chave[:35] + f"{rng.randint(0, 99_999_999):08d}"
        if c43 != chave[:43]:
            return c43 + dv_mod11(c43)


def _trocar(xml: str, velho: str, novo: str) -> str:
    if velho not in xml:
        raise RuntimeError(f"anomalia de dados: trecho não encontrado no XML: {velho[:60]!r}")
    return xml.replace(velho, novo)


def anomalia_dados(rng: random.Random, tipo: str, xml: str, chave: str, root, dt: datetime, arquivo: Path):
    """Aplica uma anomalia de dados à nota já serializada.

    Devolve (arquivo da nota, xml da nota, chave da nota no gabarito ou None, extras); extras = arquivos a mais
    [(caminho, conteúdo, chave, anomalia)]. Só usa `rng` (o sorteio de dados), nunca o das notas.
    """
    pasta, extras, rotulo = arquivo.parent, [], chave
    if tipo == "chave_invalida":                # a chave inteira (Id, chNFe, nome) com o DV errado
        ruim = chave[:43] + _dv_errado(chave[:43])
        xml, arquivo, rotulo = xml.replace(chave, ruim), pasta / arquivo.name.replace(chave, ruim), ruim
    elif tipo == "chave_divergente_protocolo":  # o protocolo autoriza outra chave
        xml = _trocar(xml, f"<chNFe>{chave}</chNFe>", f"<chNFe>{_outra_chave(rng, chave)}</chNFe>")
    elif tipo == "nao_autorizada":              # arquivo de uma nota denegada entregue como se valesse
        xml = _trocar(xml, "<cStat>100</cStat><xMotivo>Autorizado o uso da NF-e</xMotivo>",
                      "<cStat>302</cStat><xMotivo>Uso Denegado: Irregularidade fiscal do destinatario</xMotivo>")
    elif tipo == "cnpj_emitente_invalido":      # DV do CNPJ do emitente errado
        doc = _texto(root, "n:NFe/n:infNFe/n:emit/n:CNPJ")
        xml = _trocar(xml, f"<emit><CNPJ>{doc}</CNPJ>", f"<emit><CNPJ>{doc[:13]}{_dv_errado(doc[:13])}</CNPJ>")
    elif tipo == "chave_conflitante":           # a mesma chave chega de novo com outro conteúdo
        outra = _trocar(xml, "SEM VALOR FISCAL.", "SEM VALOR FISCAL. RETIFICADA.")
        extras.append((pasta / arquivo.name.replace(".xml", "-retificada.xml"), outra, chave, tipo))
    elif tipo == "evento_sem_nota":             # cancelamento de uma nota que nunca chega; a nota do lote é válida
        fantasma = _outra_chave(rng, chave)
        ev = serializar(gerar_cancelamento(rng, root, chave, dt)).replace(chave, fantasma)
        extras.append((pasta / f"{fantasma}_110111_01-procEventoNFe.xml", ev, fantasma, tipo))
        rotulo = None
    else:
        raise ValueError(tipo)
    return arquivo, xml, rotulo, extras


def batch_id(lote: str, controle_bytes: bytes) -> str:
    """Identidade da entrega (ADR 0012): <lote>__<12 primeiros hex do sha256 do controle_lote.json>.
    Mesma regra de pipelines/nfe/contract.py (teste garante que as duas não divergem)."""
    return f"{lote}__{hashlib.sha256(controle_bytes).hexdigest()[:12]}"


# ------------------------------------------------------------------------------ atalhos
ANOMALIAS_PADRAO = {"defect_rate": 0.02, "dup_rate": 0.01, "corrupt_rate": 0.005}  # usadas com --sujo


def landing_nfe() -> Path:
    """$LANDING_URI/nfe (file://; padrão do lambda4: /mnt/hdd1tb/lambda-dump/landing)."""
    uri = os.environ.get("LANDING_URI", "file:///mnt/hdd1tb/lambda-dump/landing")
    return Path(urlparse(uri).path) / "nfe"


def inbox_padrao() -> Path:
    """$LANDING_URI/nfe/inbox/lote_<AAAAMMDDTHHMMSS>: uma pasta nova por entrega."""
    return landing_nfe() / "inbox" / f"lote_{datetime.now():%Y%m%dT%H%M%S}"


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("quantidade", nargs="?", type=int, metavar="N", help="atalho para --n (ex.: gen_nfe.py 100)")
    ap.add_argument("--inbox", type=Path, help="pasta de chegada (padrão: inbox do lab, host ou container)")
    ap.add_argument("--n", type=int, default=200, help="notas por lote")
    ap.add_argument("--lotes", type=int, default=1, help="quantos lotes gerar")
    ap.add_argument("--intervalo", type=float, default=0, help="segundos entre lotes (simula chegada contínua)")
    ap.add_argument("--data-ini", type=date.fromisoformat, help="dhEmi mínimo (padrão: últimas 24h)")
    ap.add_argument("--data-fim", type=date.fromisoformat, help="dhEmi máximo")
    ap.add_argument("--seed", type=int, help="seed das notas (padrão: aleatória)")
    ap.add_argument("--seed-cadastro", type=int, default=42, help="seed do cadastro (fixa = mesmas empresas)")
    ap.add_argument("--emitentes", type=int, default=300)
    ap.add_argument("--pct-cnpj-alfa", type=float, default=0.05, help="fração de CNPJ alfanumérico")
    ap.add_argument("--pct-mudanca-cadastral", type=float, default=0.10)
    ap.add_argument("--defect-rate", type=float)
    ap.add_argument("--dup-rate", type=float)
    ap.add_argument("--corrupt-rate", type=float)
    ap.add_argument("--sujo", action="store_true",
                    help="anomalias padrão: defeitos 2%%, reenvios 1%%, truncados 0,5%% (taxas explícitas prevalecem)")
    ap.add_argument("--com-is", action="store_true", help="inclui Imposto Seletivo (simulação 2027+)")
    ap.add_argument("--sem-protocolo", action="store_true", help="raiz <NFe> em vez de <nfeProc>")
    ap.add_argument("--xsd", type=Path, help="nfe_v4.00.xsd: valida cada NF-e gerada (requer lxml)")
    ap.add_argument("--manifesto", type=Path, help="CSV com as anomalias injetadas (gabarito)")
    ap.add_argument("--cancel-rate", type=float,
                    help="fração de notas canceladas no próprio lote (procEventoNFe 110111; padrão 0, --sujo 1%%)")
    ap.add_argument("--data-anomaly-rate", type=float, default=0.0,
                    help="fração de notas com uma anomalia de dados (quarentena do silver; padrão 0, fora do --sujo)")
    ap.add_argument("--fiscal-anomaly-rate", type=float, default=0.0,
                    help="fração de notas com uma anomalia FISCAL, uma por regra do catálogo em rodízio (achados do "
                         "auditor; padrão 0, fora do --sujo)")
    ap.add_argument("--import-rate", type=float, default=0.0,
                    help="notas EXTRAS de importação (CFOP 3102, DI, II) por nota do lote (padrão 0)")
    ap.add_argument("--return-rate", type=float, default=0.0,
                    help="notas EXTRAS de devolução de uma nota do próprio lote, itens espelhados (padrão 0)")
    ap.add_argument("--truth-dir", type=Path,
                    help="gabarito em <truth-dir>/<batch_id>.csv (padrão: $LANDING_URI/nfe/truth quando --inbox "
                         "não é dado)")
    a = ap.parse_args()
    if a.quantidade is not None:
        a.n = a.quantidade
    if a.inbox is None:
        a.inbox = inbox_padrao()
        a.truth_dir = a.truth_dir or landing_nfe() / "truth"
    if a.cancel_rate is None:
        a.cancel_rate = 0.01 if a.sujo else 0.0
    for k, v in ANOMALIAS_PADRAO.items():
        if getattr(a, k) is None:
            setattr(a, k, v if a.sujo else 0.0)

    # Cada lote é uma entrega única: nunca gerar por cima de outra (D019).
    # Pasta reaproveitada mistura duas entregas sob o mesmo rótulo; manifesto em append mistura dois gabaritos.
    existentes = list(a.inbox.glob("*.xml")) if a.inbox.exists() else []
    if existentes:
        raise SystemExit(f"{a.inbox} já tem {len(existentes)} XML. Use outro nome de lote (cada lote é uma entrega única).")
    if a.manifesto and a.manifesto.exists():
        raise SystemExit(f"{a.manifesto} já existe. Um manifesto por lote; escolha outro nome.")
    if a.seed is None:                      # registrada no controle_lote.json: o lote pode ser reproduzido
        a.seed = random.SystemRandom().randrange(1, 10**9)
    print(f"seed das notas: {a.seed}  (mesma seed + mesmo período = mesmas chaves = reenvio em massa)")

    a.inbox.mkdir(parents=True, exist_ok=True)
    rng = random.Random(a.seed)
    cad = Cadastro(a.seed_cadastro, a.emitentes, n_dest_pj=a.emitentes * 3, n_dest_pf=a.emitentes * 5,
                   pct_alfa=a.pct_cnpj_alfa, pct_mudanca=a.pct_mudanca_cadastral)
    schema = None
    if a.xsd:
        from lxml import etree  # opcional: só para validação
        schema = etree.XMLSchema(etree.parse(str(a.xsd)))
    ET.register_namespace("", NS)
    ET.register_namespace("ds", DS)

    manifesto = []
    escritos = 0
    rng_ev = random.Random(a.seed ^ SEMENTE_EVENTOS)   # lambda4: sorteio dos eventos, separado das notas
    rng_dados = random.Random(a.seed ^ SEMENTE_DADOS)  # lambda4: sorteio das anomalias de dados
    lista_arquivos: list[dict] = []
    soma_vnf = D("0")
    dh_emi: list[datetime] = []

    def registrar(caminho: Path) -> None:
        lista_arquivos.append({"nome": caminho.name, "bytes": caminho.stat().st_size,
                               "sha256": sha256_arquivo(caminho)})

    # lambda4, marco 3: anomalias fiscais e notas extras (importação, devolução de nota do lote)
    rng_fis = random.Random(a.seed ^ SEMENTE_FISCAL)
    rng_imp = random.Random(a.seed ^ SEMENTE_IMPORTACAO)
    rng_dev = random.Random(a.seed ^ SEMENTE_DEVOLUCAO)
    rodizio = itertools.cycle(ROTULOS_FISCAIS)
    pendentes: list[str] = []
    originais: list[dict] = []
    numeracao_extra: dict[tuple[str, int], int] = {}
    extras_notas = [0]

    def nota_extra(tipo: str, rng_x: random.Random, dt_base: datetime, lote: int, cont: dict) -> None:
        nonlocal escritos, soma_vnf
        rotulo = ROTULO_IMPORTACAO if tipo == "importacao" else ROTULO_DEVOLUCAO
        quer = rotulo in pendentes
        kw: dict = {}
        if tipo == "importacao":
            contrib = cad.emitente(rng_x)
            while contrib.em(dt_base.date()).uf != "GO":   # perspectiva SEFAZ-GO: o importador é de GO
                contrib = cad.emitente(rng_x)
            dt_x, serie_x = dt_base, SERIE_IMPORTACAO
        else:
            cands = [o for o in originais if any(i["perfil"] != "normal" for i in o["itens"])] if quer else []
            o = rng_x.choice(cands or originais)
            quer = quer and bool(cands)
            fim_janela = datetime.combine(a.data_fim, datetime.max.time().replace(microsecond=0)) if a.data_fim \
                else o["dt"] + timedelta(days=15)
            dt_x = min(o["dt"] + timedelta(days=rng_x.randint(1, 15), seconds=rng_x.randint(0, 86399)), fim_janela)
            if dt_x <= o["dt"]:
                dt_x = o["dt"] + timedelta(seconds=1)
            contrib, serie_x = o["contrib"], SERIE_DEVOLUCAO
            kw = {"destinatario": o["dest"], "ref": o}
        chave_n = (contrib.base.doc, serie_x)
        info_x = {"prox_nnf": numeracao_extra.get(chave_n, 0)}
        chave_x, root_x, nfe_x, _ = gerar_nota(rng_x, cad, dt_x, a, tipo=tipo, fiscal=[rotulo] if quer else None,
                                               info=info_x, emitente=contrib, serie=serie_x, **kw)
        numeracao_extra[chave_n] = info_x["prox_nnf"]
        arquivo_x = a.inbox / f"{chave_x}-{'procNFe' if not a.sem_protocolo else 'nfe'}.xml"
        escrever_atomico(arquivo_x, serializar(root_x))
        escritos += 1
        extras_notas[0] += 1
        registrar(arquivo_x)
        soma_vnf += D(_texto(nfe_x, "n:infNFe/n:total/n:ICMSTot/n:vNF") or "0")
        dh_emi.append(dt_x)
        cont[tipo] = cont.get(tipo, 0) + 1
        if "fiscal_item" in info_x:
            manifesto.append((lote, arquivo_x.name, chave_x, rotulo, info_x["fiscal_item"]))
            pendentes.remove(rotulo)
            cont["fiscal"] = cont.get("fiscal", 0) + 1
    for lote in range(1, a.lotes + 1):
        agora = datetime.now().replace(microsecond=0)
        ini = datetime.combine(a.data_ini, datetime.min.time()) if a.data_ini else agora - timedelta(days=1)
        fim = datetime.combine(a.data_fim, datetime.max.time().replace(microsecond=0)) if a.data_fim else agora
        janela = max(1, int((fim - ini).total_seconds()))
        cont = {"ok": 0, "defeito": 0, "dup": 0, "corrompido": 0}
        for _ in range(a.n):
            dt = ini + timedelta(seconds=rng.randint(0, janela))
            defeito = rng.choice(["tot_cbs_divergente", "vbc_ibscbs_divergente", "cclasstrib_incoerente"]) \
                if rng.random() < a.defect_rate else ""
            # lambda4: anomalia fiscal, sorteio próprio. O rótulo sorteado fica pendente até uma nota ter item que
            # lhe caiba; os três defeitos do original entram pelo mesmo caminho do --defect-rate (`defeito`)
            if a.fiscal_anomaly_rate and rng_fis.random() < a.fiscal_anomaly_rate:
                pendentes.append(next(rodizio))
            info, fiscal_aplicado, defeito_fiscal = {}, None, ""
            if pendentes and not defeito:
                defeito_fiscal = next((r for r in pendentes if r in DEFEITOS_ORIGINAIS), "")
            de_item = [] if defeito or defeito_fiscal else \
                [r for r in pendentes if r not in DEFEITOS_ORIGINAIS + (ROTULO_IMPORTACAO, ROTULO_DEVOLUCAO)]
            chave, root, nfe, _ = gerar_nota(rng, cad, dt, a, defeito or defeito_fiscal, fiscal=de_item, info=info)
            if defeito_fiscal:
                fiscal_aplicado = (defeito_fiscal, ITEM_DO_DEFEITO.get(defeito_fiscal, ""))
            elif "fiscal_item" in info:
                fiscal_aplicado = (info["fiscal"], info["fiscal_item"])
            if schema is not None and not defeito:
                from lxml import etree
                if not schema.validate(etree.fromstring(serializar(nfe).encode())):
                    raise SystemExit(f"XSD inválido ({chave}): {schema.error_log.last_error}")
            xml = serializar(root)
            sufixo = "procNFe" if not a.sem_protocolo else "nfe"
            arquivo = a.inbox / f"{chave}-{sufixo}.xml"
            corrompido = rng.random() < a.corrupt_rate
            if corrompido:
                xml = xml[: rng.randint(200, len(xml) // 2)]           # truncado no transporte
                manifesto.append((lote, arquivo.name, chave, "xml_corrompido", ""))
                cont["corrompido"] += 1
            cancelar = bool(a.cancel_rate and not a.sem_protocolo and not corrompido and not fiscal_aplicado
                            and rng_ev.random() < a.cancel_rate)
            extras, chave_gabarito, tipo_dados = [], chave, None
            if (a.data_anomaly_rate and not a.sem_protocolo and not corrompido and not cancelar and not defeito
                    and not fiscal_aplicado and rng_dados.random() < a.data_anomaly_rate):
                tipo_dados = rng_dados.choice(ANOMALIAS_DADOS)
                arquivo, xml, rotulo, extras = anomalia_dados(rng_dados, tipo_dados, xml, chave, root, dt, arquivo)
                if rotulo:
                    manifesto.append((lote, arquivo.name, rotulo, tipo_dados, ""))
                    chave_gabarito = rotulo           # o reenvio desta nota leva a mesma chave (inválida) no gabarito
                cont["dados"] = cont.get("dados", 0) + 1
            escrever_atomico(arquivo, xml)
            escritos += 1
            registrar(arquivo)
            soma_vnf += D(_texto(nfe, "n:infNFe/n:total/n:ICMSTot/n:vNF") or "0")
            dh_emi.append(dt)
            for caminho, conteudo_extra, chave_extra, tipo_extra in extras:
                escrever_atomico(caminho, conteudo_extra)
                escritos += 1
                registrar(caminho)
                manifesto.append((lote, caminho.name, chave_extra, tipo_extra, ""))
            if cancelar:
                ev = a.inbox / f"{chave}_110111_01-procEventoNFe.xml"
                escrever_atomico(ev, serializar(gerar_cancelamento(rng_ev, root, chave, dt)))
                escritos += 1
                registrar(ev)
                manifesto.append((lote, ev.name, chave, "cancelada", ""))
            if defeito:
                manifesto.append((lote, arquivo.name, chave, defeito, ITEM_DO_DEFEITO.get(defeito, "")))
                cont["defeito"] += 1
            if fiscal_aplicado:
                rotulo_f, item_f = fiscal_aplicado
                manifesto.append((lote, arquivo.name, chave, rotulo_f, item_f))
                pendentes.remove(rotulo_f)
                cont["fiscal"] = cont.get("fiscal", 0) + 1
            elif (info.get("tipo") in ("venda", "venda_ind") and not corrompido and not cancelar
                  and tipo_dados is None and not defeito):
                originais.append({"chave": chave, "dt": dt, "contrib": info["contrib"], "dest": info["dest"],
                                  "itens": info["itens"]})   # nota limpa que uma devolução extra pode referenciar
            if rng.random() < a.dup_rate:                               # reenvio do mesmo documento
                dup = a.inbox / f"{chave}-{sufixo}-reenvio{rng.randint(1, 9)}.xml"
                escrever_atomico(dup, xml)
                escritos += 1
                registrar(dup)
                manifesto.append((lote, dup.name, chave_gabarito, "duplicada", ""))
                cont["dup"] += 1
            cont["ok"] += 1
            # lambda4: notas extras, cada tipo com o seu sorteio (as notas do sorteio original não mudam)
            if a.import_rate and rng_imp.random() < a.import_rate:
                nota_extra("importacao", rng_imp, dt, lote, cont)
            if a.return_rate and originais and rng_dev.random() < a.return_rate:
                nota_extra("devolucao", rng_dev, dt, lote, cont)
        print(f"lote {lote}/{a.lotes}: {cont['ok']} notas -> {a.inbox} "
              f"(defeitos={cont['defeito']} dup={cont['dup']} corrompidos={cont['corrompido']}"
              + "".join(f" {k}={cont[k]}" for k in ("dados", "fiscal", "importacao", "devolucao") if k in cont)
              + (f" fiscais pendentes={len(pendentes)}" if pendentes else "") + ")", flush=True)
        if lote < a.lotes and a.intervalo:
            time.sleep(a.intervalo)

    if a.manifesto and manifesto:
        with open(a.manifesto, "w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow(["lote", "arquivo", "chave", "anomalia"])
            w.writerows(m[:4] for m in manifesto)       # o manifesto do original fica com as suas 4 colunas

    # Arquivo de controle (trailer): a origem declara quantos arquivos enviou. A ctrl_lote compara com o Volume
    # e acusa INCOMPLETO se o upload parar no meio. Escrito por último: só existe se a geração terminou.
    controle = {"lote": a.inbox.name, "arquivos": escritos, "notas": a.n * a.lotes + extras_notas[0], "seed": a.seed,
                "gerado_em": datetime.now().replace(microsecond=0).isoformat(),
                # lambda4, contrato 2: o que a origem declara, arquivo por arquivo
                "contrato": CONTRATO_CONTROLE, "versao_gerador": VERSAO_GERADOR, "soma_vnf": fmt(soma_vnf),
                "dh_emi_min": min(dh_emi).strftime("%Y-%m-%dT%H:%M:%S-03:00") if dh_emi else None,
                "dh_emi_max": max(dh_emi).strftime("%Y-%m-%dT%H:%M:%S-03:00") if dh_emi else None,
                "arquivos_lista": sorted(lista_arquivos, key=lambda f: f["nome"])}
    conteudo = json.dumps(controle, ensure_ascii=False)
    escrever_atomico(a.inbox / "controle_lote.json", conteudo)
    print(f"controle: {a.inbox / 'controle_lote.json'} ({escritos} arquivos)")

    if a.truth_dir:  # lambda4: gabarito fora da entrega, nomeado pela identidade do lote (ADR 0012)
        a.truth_dir.mkdir(parents=True, exist_ok=True)
        destino = a.truth_dir / f"{batch_id(a.inbox.name, conteudo.encode('utf-8'))}.csv"
        with open(destino, "w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow(["lote", "arquivo", "chave", "anomalia", "item"])   # item: nItem da anomalia fiscal
            w.writerows(manifesto)
        print(f"gabarito: {destino} ({len(manifesto)} linhas)")



if __name__ == "__main__":
    main()
