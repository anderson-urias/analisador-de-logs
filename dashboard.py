import sys
import glob
import pandas as pd
import plotly.express as px
import streamlit as st
from pathlib import Path

BASE_DIR = str(Path(__file__).parent)
GOLD_DIR = str(Path(BASE_DIR) / "data" / "data_gold")


# =============================================================================
# UTILITÁRIOS
# =============================================================================

@st.cache_data
def load_gold(name: str) -> pd.DataFrame:
    path = str(Path(GOLD_DIR) / f"{name}.parquet")
    if not Path(path).exists():
        return pd.DataFrame()
    return pd.read_parquet(path)


def gold_missing(df: pd.DataFrame, name: str) -> bool:
    if df.empty:
        st.warning(f"Arquivo Gold não encontrado: `{name}.parquet`. Rode o `load.py` primeiro.")
        return True
    return False


# =============================================================================
# DASHBOARD
# =============================================================================

st.set_page_config(
    page_title="Auditoria de Acesso — zanbil.ir",
    page_icon="🔒",
    layout="wide",
)

st.title("🔒 Auditoria de Segurança — Web Server Logs")
st.caption("Dataset: zanbil.ir (e-commerce iraniano) · Janeiro 2019 · Nginx Combined Log Format")

tab_overview, tab_security, tab_bots, tab_endpoints, tab_gov = st.tabs([
    "📊 Visão Geral",
    "🚨 Segurança",
    "🤖 Bots",
    "🔗 Endpoints",
    "🛡️ Governança",
])


# ── Aba 1: Visão Geral ───────────────────────────────────────────────────────
with tab_overview:
    st.header("Visão Geral do Tráfego")

    col1, col2, col3, col4 = st.columns(4)

    df_device = load_gold("kpi_device_type")
    if not df_device.empty:
        total = df_device["total"].sum()
        bots = df_device[df_device["device_type"] == "Bot"]["total"].sum()
        mobile = df_device[df_device["device_type"] == "Mobile"]["total"].sum()
        desktop = df_device[df_device["device_type"] == "Desktop"]["total"].sum()
        col1.metric("Total de Requisições", f"{total:,}")
        col2.metric("Bots", f"{bots:,}", f"{bots/total*100:.1f}%")
        col3.metric("Mobile", f"{mobile:,}", f"{mobile/total*100:.1f}%")
        col4.metric("Desktop", f"{desktop:,}", f"{desktop/total*100:.1f}%")

    st.divider()

    col_left, col_right = st.columns(2)

    with col_left:
        st.subheader("Tráfego por Tipo de Dispositivo")
        if not gold_missing(df_device, "kpi_device_type"):
            fig = px.pie(df_device, names="device_type", values="total",
                         color_discrete_sequence=px.colors.qualitative.Set2)
            st.plotly_chart(fig, use_container_width=True)

    with col_right:
        st.subheader("Tráfego por Hora do Dia (horário do Irã)")
        df_hourly = load_gold("kpi_hourly_traffic")
        if not gold_missing(df_hourly, "kpi_hourly_traffic"):
            fig = px.bar(df_hourly, x="hora", y="total",
                         labels={"hora": "Hora", "total": "Requisições"},
                         color_discrete_sequence=["#636EFA"])
            st.plotly_chart(fig, use_container_width=True)

    st.subheader("Distribuição de Status HTTP por Dia")
    df_status = load_gold("kpi_status_codes")
    if not gold_missing(df_status, "kpi_status_codes"):
        fig = px.bar(df_status, x="data", y="total", color=df_status["status_code"].astype(str),
                     labels={"data": "Data", "total": "Requisições", "color": "Status"},
                     color_discrete_sequence=px.colors.qualitative.Plotly)
        st.plotly_chart(fig, use_container_width=True)


# ── Aba 2: Segurança ─────────────────────────────────────────────────────────
with tab_security:
    st.header("Análise de Segurança")

    df_ips = load_gold("kpi_top_ips")
    if not gold_missing(df_ips, "kpi_top_ips"):
        st.subheader("Top 20 IPs por Volume de Requisições")
        top20 = df_ips.head(20)
        fig = px.bar(top20, x="total_requisicoes", y="ip_proxy",
                     orientation="h", color="origem",
                     hover_data=["hostname"],
                     labels={"total_requisicoes": "Requisições", "ip_proxy": "IP", "origem": "Origem"},
                     color_discrete_sequence=px.colors.qualitative.Safe)
        fig.update_layout(yaxis={"categoryorder": "total ascending"})
        st.plotly_chart(fig, use_container_width=True)

        st.subheader("Distribuição de Origem do Tráfego")
        origem_dist = (
            df_ips.groupby("origem")["total_requisicoes"]
            .sum()
            .reset_index()
            .sort_values("total_requisicoes", ascending=False)
        )
        fig2 = px.pie(origem_dist, names="origem", values="total_requisicoes",
                      color_discrete_sequence=px.colors.qualitative.Safe)
        st.plotly_chart(fig2, use_container_width=True)

    st.subheader("Endpoints com Mais Erros 404")
    df_404 = load_gold("kpi_error_404")
    if not gold_missing(df_404, "kpi_error_404"):
        fig = px.bar(df_404.head(20), x="total_404", y="endpoint",
                     orientation="h",
                     labels={"total_404": "Total 404", "endpoint": "Endpoint"},
                     color_discrete_sequence=["#EF553B"])
        fig.update_layout(yaxis={"categoryorder": "total ascending"})
        st.plotly_chart(fig, use_container_width=True)


# ── Aba 3: Bots ───────────────────────────────────────────────────────────────
with tab_bots:
    st.header("Análise de Bots e Crawlers")

    df_bots = load_gold("kpi_top_bots")
    if not gold_missing(df_bots, "kpi_top_bots"):
        st.subheader("Top Bots Identificados por Hostname")
        fig = px.bar(df_bots.head(20), x="total_requisicoes", y="hostname",
                     orientation="h", color="origem",
                     labels={"total_requisicoes": "Requisições", "hostname": "Bot / Hostname"},
                     color_discrete_sequence=px.colors.qualitative.Vivid)
        fig.update_layout(yaxis={"categoryorder": "total ascending"})
        st.plotly_chart(fig, use_container_width=True)

        st.subheader("Detalhamento")
        st.dataframe(df_bots, use_container_width=True)


# ── Aba 4: Endpoints ─────────────────────────────────────────────────────────
with tab_endpoints:
    st.header("Análise de Endpoints")

    col1, col2 = st.columns(2)

    with col1:
        st.subheader("Top Prefixos de Caminho")
        df_ep = load_gold("kpi_endpoints")
        if not gold_missing(df_ep, "kpi_endpoints"):
            fig = px.bar(df_ep.head(20), x="total", y="endpoint_prefixo",
                         orientation="h",
                         labels={"total": "Requisições", "endpoint_prefixo": "Prefixo"},
                         color_discrete_sequence=["#00CC96"])
            fig.update_layout(yaxis={"categoryorder": "total ascending"})
            st.plotly_chart(fig, use_container_width=True)

    with col2:
        st.subheader("Produtos Mais Acessados")
        df_prod = load_gold("kpi_top_products")
        if not gold_missing(df_prod, "kpi_top_products"):
            fig = px.bar(df_prod.head(20), x="total_acessos", y="produto_id",
                         orientation="h",
                         labels={"total_acessos": "Acessos", "produto_id": "ID do Produto"},
                         color_discrete_sequence=["#AB63FA"])
            fig.update_layout(yaxis={"categoryorder": "total ascending"})
            st.plotly_chart(fig, use_container_width=True)


# ── Aba 5: Governança ─────────────────────────────────────────────────────────
with tab_gov:
    st.header("Governança e Privacidade (LGPD)")

    st.info(
        "**Dados pessoais presentes nos logs:** endereços IP são considerados dados pessoais "
        "segundo a LGPD (Lei 13.709/2018) e o GDPR europeu. A arquitetura deste projeto trata "
        "esse risco com as seguintes medidas:"
    )

    st.markdown("""
    | Medida | Implementação |
    |---|---|
    | **Separação por camada** | Bronze (bruto, acesso restrito) → Silver (estruturado) → Gold (agregado, sem IPs individuais) |
    | **Retenção controlada** | Arquivos Silver particionados por data permitem exclusão seletiva por período |
    | **Anonimização futura** | A arquitetura permite substituir `ip_proxy` por hash em fases futuras |
    | **Dados de controle** | IPs são cruzados com `hostnames` apenas na camada Gold/KPIs; não são expostos no dashboard |
    | **Blacklist de IPs** | Tabela `ip_blacklist` no SQLite centraliza IPs bloqueados com rastreabilidade |
    """)

    st.subheader("Distribuição de Origem do Tráfego (anonimizada)")
    df_ips = load_gold("kpi_top_ips")
    if not df_ips.empty:
        origem_agg = (
            df_ips.groupby("origem")["total_requisicoes"]
            .sum()
            .reset_index()
            .sort_values("total_requisicoes", ascending=False)
        )
        fig = px.bar(origem_agg, x="origem", y="total_requisicoes",
                     labels={"origem": "Categoria de Origem", "total_requisicoes": "Requisições"},
                     color_discrete_sequence=["#19D3F3"])
        st.plotly_chart(fig, use_container_width=True)
