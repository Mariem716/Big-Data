
from pathlib import Path
import sqlite3
import json

import pandas as pd
import streamlit as st


# =========================================================
# 1. CONFIGURATION
# =========================================================

ROOT_DIR = Path(__file__).resolve().parents[1]

ALERTS_PATH = ROOT_DIR / "stream" / "logs" / "alerts.csv"
CONSUMER_PATH = ROOT_DIR / "stream" / "logs" / "consumer_journal.csv"

DB_PATH = ROOT_DIR / "results" / "serving" / "mr2_batch_v1.sqlite"

SGD_METRICS_PATH = ROOT_DIR / "ml" / "results" / "evaluation_v1.json"
RF_METRICS_PATH = ROOT_DIR / "ml" / "results" / "evaluation_rf_v1.json"

st.set_page_config(
    page_title="PaySim | Fraud Monitoring",
    page_icon="🔎",
    layout="wide"
)


# =========================================================
# 2. STYLE
# =========================================================

st.markdown("""
<style>
    .main {
        background-color: #f7f9fc;
    }

    .block-container {
        padding-top: 1.8rem;
        padding-bottom: 2rem;
    }

    h1, h2, h3 {
        color: #172b4d;
    }

    div[data-testid="stMetric"] {
        background-color: white;
        border: 1px solid #e6eaf0;
        padding: 15px;
        border-radius: 12px;
    }

    div[data-testid="stMetric"] label {
        color: #52627a;
    }

    .subtitle {
        color: #64748b;
        font-size: 15px;
    }
</style>
""", unsafe_allow_html=True)


# =========================================================
# 3. CHARGEMENT DES DONNEES
# =========================================================

@st.cache_data
def load_csv(path):
    if not path.exists():
        return pd.DataFrame()

    return pd.read_csv(path, low_memory=False)


@st.cache_data
def load_json(path):
    if not path.exists():
        return {}

    with open(path, "r", encoding="utf-8") as file:
        return json.load(file)


@st.cache_data
def load_profiles_summary():
    if not DB_PATH.exists():
        return None

    connection = sqlite3.connect(
        f"file:{DB_PATH.as_posix()}?mode=ro",
        uri=True
    )

    try:
        result = pd.read_sql_query("""
            SELECT
                version,
                COUNT(*) AS total_profiles,
                MIN(step) AS first_step,
                MAX(step) AS last_step
            FROM mr2_profiles
            GROUP BY version
        """, connection)

        return result

    finally:
        connection.close()


def search_profiles(account, step_limit, limit=100):

    if not DB_PATH.exists():
        return pd.DataFrame()

    connection = sqlite3.connect(
        f"file:{DB_PATH.as_posix()}?mode=ro",
        uri=True
    )

    try:
        query = """
            SELECT
                nameOrig,
                step,
                subset,
                nbOperations24,
                sommeMontants24,
                moyenneHistorique24,
                ecartMontantCourant,
                tauxTransfer24,
                tauxCashOut24,
                historyStatus,
                version
            FROM mr2_profiles
            WHERE step <= ?
        """

        params = [int(step_limit)]

        if account.strip():
            query += " AND nameOrig = ?"
            params.append(account.strip())

        query += " ORDER BY step DESC LIMIT ?"
        params.append(int(limit))

        return pd.read_sql_query(query, connection, params=params)

    finally:
        connection.close()


# =========================================================
# 4. IDENTIFICATION DE L'ORIGINE DES ALERTES
# =========================================================

def classify_alert_reason(reason):

    if pd.isna(reason):
        return "Origine inconnue"

    reason = str(reason).upper().strip()

    rule_triggered = "REGLE_TRANSFER_SUP_200000" in reason
    ml_triggered = "SEUIL_ML_ATTEINT" in reason

    if rule_triggered and ml_triggered:
        return "Règle métier + ML"

    elif rule_triggered:
        return "Règle métier"

    elif ml_triggered:
        return "Machine Learning"

    else:
        return "Origine inconnue"


# Chargement des journaux

alerts = load_csv(ALERTS_PATH)
consumer = load_csv(CONSUMER_PATH)

sgd_metrics = load_json(SGD_METRICS_PATH)
rf_metrics = load_json(RF_METRICS_PATH)


# Ajout de l'origine à chaque alerte
# Cette information est déduite de la colonne reason existante.

if not alerts.empty and "reason" in alerts.columns:

    alerts["origine_alerte"] = alerts["reason"].apply(
        classify_alert_reason
    )


# =========================================================
# 5. FONCTIONS UTILITAIRES
# =========================================================

def format_number(value):
    return f"{int(value):,}".replace(",", " ")


def show_missing_file(path):
    st.warning(
        f"Fichier introuvable : {path.relative_to(ROOT_DIR)}"
    )


def display_dataframe(df):

    if isinstance(df, pd.DataFrame) and df.empty:
        st.info("Aucune donnée disponible.")

    else:
        st.dataframe(
            df,
            use_container_width=True,
            hide_index=True
        )


def get_numeric_sum(df, column):

    if df.empty or column not in df.columns:
        return 0

    return pd.to_numeric(
        df[column],
        errors="coerce"
    ).fillna(0).sum()


# =========================================================
# 6. SIDEBAR
# =========================================================

st.sidebar.title("🔎 PaySim Monitoring")

st.sidebar.caption(
    "Système de détection de fraude financière"
)

page = st.sidebar.radio(
    "Navigation",
    [
        "Vue générale",
        "Alertes",
        "Profils historiques",
        "Machine Learning"
    ]
)

st.sidebar.divider()

st.sidebar.caption(
    "Projet Big Data - Détection de fraude"
)


# =========================================================
# 7. VUE GENERALE
# =========================================================

if page == "Vue générale":

    st.title("📊 Tableau de bord de détection de fraude")

    st.markdown(
        '<p class="subtitle">Surveillance des transactions PaySim '
        'et des alertes générées par le système hybride.</p>',
        unsafe_allow_html=True
    )

    total_transactions = len(consumer)
    total_alerts = len(alerts)

    total_frauds = 0

    if (
        not consumer.empty
        and "ground_truth_isFraud" in consumer.columns
    ):

        total_frauds = int(
            pd.to_numeric(
                consumer["ground_truth_isFraud"],
                errors="coerce"
            ).fillna(0).sum()
        )

    fraud_rate = (
        total_frauds / total_transactions * 100
        if total_transactions else 0
    )

    # Indicateurs principaux

    col1, col2, col3, col4 = st.columns(4)

    col1.metric(
        "Transactions traitées",
        format_number(total_transactions)
    )

    col2.metric(
        "Alertes générées",
        format_number(total_alerts)
    )

    col3.metric(
        "Fraudes réelles",
        format_number(total_frauds)
    )

    col4.metric(
        "Taux de fraude réel",
        f"{fraud_rate:.2f}%"
    )

    st.divider()

    # Répartition des transactions et des alertes

    left, right = st.columns(2)

    with left:

        st.subheader("Alertes par type de transaction")

        if (
            not alerts.empty
            and "type" in alerts.columns
        ):

            chart = alerts["type"].value_counts()

            st.bar_chart(chart)

        else:

            st.info("Données des alertes indisponibles.")

    with right:

        st.subheader("Transactions traitées par type")

        if (
            not consumer.empty
            and "type" in consumer.columns
        ):

            chart = consumer["type"].value_counts()

            st.bar_chart(chart)

        else:

            st.info("Journal du consommateur indisponible.")

    st.divider()

    # Répartition des alertes selon leur origine

    st.subheader("Alertes selon leur origine")

    if (
        not alerts.empty
        and "origine_alerte" in alerts.columns
    ):

        origins = alerts["origine_alerte"].value_counts()

        st.bar_chart(origins)

        display_dataframe(
            origins.rename_axis("Origine").reset_index(
                name="Nombre d'alertes"
            )
        )

    else:

        st.info(
            "La colonne reason est nécessaire pour identifier "
            "l'origine des alertes."
        )

    st.divider()

    # Dernières alertes

    st.subheader("Dernières alertes")

    if not alerts.empty:

        recent = alerts.copy()

        if "created_at" in recent.columns:

            recent = recent.sort_values(
                "created_at",
                ascending=False
            )

        display_dataframe(recent.head(10))

    else:

        st.info("Aucune alerte disponible.")


# =========================================================
# 8. PAGE ALERTES
# =========================================================

elif page == "Alertes":

    st.title("🚨 Alertes détectées par le système hybride")

    st.markdown(
        "Consultation des alertes générées par la règle métier "
        "et le modèle de Machine Learning."
    )

    if alerts.empty:

        show_missing_file(ALERTS_PATH)

    else:

        filtered = alerts.copy()

        # -------------------------------------------------
        # FILTRE PAR TYPE
        # -------------------------------------------------

        st.subheader("Filtres")

        if "type" in filtered.columns:

            types = sorted(
                filtered["type"].dropna().unique().tolist()
            )

            selected_types = st.multiselect(
                "Type de transaction",
                options=types,
                default=types
            )

            filtered = filtered[
                filtered["type"].isin(selected_types)
            ]

        # -------------------------------------------------
        # FILTRE PAR ORIGINE
        # -------------------------------------------------

        if "origine_alerte" in filtered.columns:

            origins = sorted(
                filtered["origine_alerte"].dropna().unique().tolist()
            )

            selected_origins = st.multiselect(
                "Origine de l'alerte",
                options=origins,
                default=origins
            )

            filtered = filtered[
                filtered["origine_alerte"].isin(selected_origins)
            ]

        # -------------------------------------------------
        # FILTRE PAR PERIODE
        # -------------------------------------------------

        if "step" in filtered.columns:

            filtered["step"] = pd.to_numeric(
                filtered["step"],
                errors="coerce"
            )

            valid_steps = filtered["step"].dropna()

            if not valid_steps.empty:

                min_step = int(valid_steps.min())
                max_step = int(valid_steps.max())

                if min_step < max_step:

                    selected_steps = st.slider(
                        "Période (steps PaySim)",
                        min_value=min_step,
                        max_value=max_step,
                        value=(min_step, max_step)
                    )

                    filtered = filtered[
                        filtered["step"].between(
                            selected_steps[0],
                            selected_steps[1]
                        )
                    ]

                else:

                    st.caption(
                        f"Step disponible : {min_step}"
                    )

        st.divider()

        # -------------------------------------------------
        # INDICATEURS
        # -------------------------------------------------

        col1, col2, col3 = st.columns(3)

        col1.metric(
            "Nombre d'alertes",
            format_number(len(filtered))
        )

        amount = get_numeric_sum(
            filtered,
            "amount"
        )

        col2.metric(
            "Montant total concerné",
            f"{amount:,.2f}"
        )

        if (
            "score" in filtered.columns
            and not filtered.empty
        ):

            avg_score = pd.to_numeric(
                filtered["score"],
                errors="coerce"
            ).mean()

        else:

            avg_score = 0

        col3.metric(
            "Score ML moyen",
            f"{avg_score:.4f}"
        )

        st.divider()

        # -------------------------------------------------
        # GRAPHIQUES
        # -------------------------------------------------

        left, right = st.columns(2)

        with left:

            st.subheader("Alertes par type")

            if (
                not filtered.empty
                and "type" in filtered.columns
            ):

                st.bar_chart(
                    filtered["type"].value_counts()
                )

        with right:

            st.subheader("Alertes selon leur origine")

            if (
                not filtered.empty
                and "origine_alerte" in filtered.columns
            ):

                st.bar_chart(
                    filtered["origine_alerte"].value_counts()
                )

        st.divider()

        st.subheader("Évolution des alertes par step")

        if (
            not filtered.empty
            and "step" in filtered.columns
        ):

            st.line_chart(
                filtered.groupby("step").size()
            )

        st.divider()

        # -------------------------------------------------
        # DETAIL DES ALERTES
        # -------------------------------------------------

        st.subheader("Détail des alertes")

        if filtered.empty:

            st.info(
                "Aucune alerte ne correspond aux filtres sélectionnés."
            )

        else:

            display_dataframe(filtered)

        st.caption(
            "Une alerte est un indicateur d'investigation. "
            "Elle ne constitue pas une preuve certaine de fraude."
        )


# =========================================================
# 9. PROFILS HISTORIQUES
# =========================================================

elif page == "Profils historiques":

    st.title("🗂️ Profils historiques des comptes")

    st.markdown(
        "Consultation des profils calculés par MR2 et stockés "
        "dans la base SQLite."
    )

    if not DB_PATH.exists():

        show_missing_file(DB_PATH)

    else:

        summary = load_profiles_summary()

        if summary is not None:

            st.subheader("Résumé des profils")

            display_dataframe(summary)

        st.divider()

        st.subheader("Rechercher un profil")

        account = st.text_input(
            "Identifiant du compte (nameOrig)",
            placeholder="Exemple : C601768975"
        )

        step_limit = st.number_input(
            "Step maximal",
            min_value=1,
            max_value=743,
            value=743
        )

        limit = st.selectbox(
            "Nombre maximal de résultats",
            [20, 50, 100, 500],
            index=2
        )

        if st.button("Rechercher les profils"):

            profiles = search_profiles(
                account,
                step_limit,
                limit
            )

            if profiles.empty:

                st.warning("Aucun profil trouvé.")

            else:

                st.success(
                    f"{len(profiles)} profil(s) trouvé(s)."
                )

                display_dataframe(profiles)

        st.caption(
            "La recherche utilise les profils historiques MR2. "
            "Pour une transaction au step s, MR2 utilise uniquement "
            "l'historique des steps strictement inférieurs à s."
        )


# =========================================================
# 10. MACHINE LEARNING
# =========================================================

elif page == "Machine Learning":

    st.title("🤖 Évaluation des modèles de Machine Learning")

    st.markdown(
        "Comparaison des résultats obtenus sur le jeu de test "
        "avec le découpage temporel."
    )

    comparison = pd.DataFrame({
        "Modèle": ["SGDClassifier", "Random Forest"],
        "Précision": [0.225848, 0.658898],
        "Rappel": [0.281949, 0.248403],
        "F1-score": [0.250799, 0.360789],
        "PR-AUC": [0.210521, 0.352316]
    })

    st.subheader("Comparaison des performances sur le test")

    comparison_display = comparison.copy()

    for column in [
        "Précision",
        "Rappel",
        "F1-score",
        "PR-AUC"
    ]:

        comparison_display[column] = (
            comparison_display[column].map(
                lambda value: f"{value:.4f}"
            )
        )

    display_dataframe(comparison_display)

    st.bar_chart(
        comparison.set_index("Modèle")[
            [
                "Précision",
                "Rappel",
                "F1-score",
                "PR-AUC"
            ]
        ]
    )

    st.divider()

    st.subheader("Matrice de confusion")

    model_choice = st.selectbox(
        "Choisir le modèle",
        ["Random Forest", "SGDClassifier"]
    )

    if model_choice == "Random Forest":

        matrix = pd.DataFrame(
            [[88053, 161], [941, 311]],
            index=[
                "Réel : Non fraude",
                "Réel : Fraude"
            ],
            columns=[
                "Prédit : Non fraude",
                "Prédit : Fraude"
            ]
        )

        threshold = 0.9577599962796856

    else:

        matrix = pd.DataFrame(
            [[87004, 1210], [899, 353]],
            index=[
                "Réel : Non fraude",
                "Réel : Fraude"
            ],
            columns=[
                "Prédit : Non fraude",
                "Prédit : Fraude"
            ]
        )

        threshold = 0.9393012250087852

    st.write(
        f"Seuil de décision : **{threshold:.6f}**"
    )

    st.dataframe(
        matrix,
        use_container_width=True
    )

    st.info(
        "Le Random Forest obtient le meilleur F1-score et la meilleure "
        "PR-AUC sur le test. Le SGDClassifier présente un rappel légèrement "
        "plus élevé. Le Random Forest est retenu comme modèle principal."
    )


# =========================================================
# 11. FOOTER
# =========================================================

st.sidebar.divider()

st.sidebar.caption("PaySim Fraud Detection")

st.sidebar.caption(
    "Alertes • Profils • Machine Learning"
)
