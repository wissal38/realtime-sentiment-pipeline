import glob
import pandas as pd
import streamlit as st

EXPORT = r"C:\bigdata-sentiment\spark\export"

st.set_page_config(page_title="Sentiment en temps réel", layout="wide")
st.title("Analyse de sentiments en temps réel")
st.caption("Sentiment140 · HDFS · Pig · Hive · Spark MLlib · Kafka · Spark Structured Streaming")

@st.cache_data
def load(name):
    files = glob.glob(f"{EXPORT}\\{name}\\part-*.csv")
    return pd.read_csv(files[0])

summary = load("summary").iloc[0]
confusion = load("confusion")
per_minute = load("per_minute")
sample = load("sample")

total = int(summary["total"])
pos = int(summary["positifs"])
acc = summary["corrects"] / total

c1, c2, c3, c4 = st.columns(4)
c1.metric("Tweets traités", f"{total:,}".replace(",", " "))
c2.metric("Positifs", f"{pos / total:.1%}")
c3.metric("Négatifs", f"{(total - pos) / total:.1%}")
c4.metric("Précision (accuracy)", f"{acc:.1%}")

left, right = st.columns(2)

with left:
    st.subheader("Débit : tweets par minute")
    pm = per_minute.copy()
    pm["minute"] = pd.to_datetime(pm["minute"])
    st.bar_chart(pm.set_index("minute")["n"])

with right:
    st.subheader("Positifs et négatifs par minute")
    pm["négatifs"] = pm["n"] - pm["positifs"]
    st.area_chart(pm.set_index("minute")[["positifs", "négatifs"]])

st.subheader("Matrice de confusion")
mat = confusion.pivot(index="true_label", columns="prediction", values="count").fillna(0).astype(int)
mat.index = ["Réel négatif", "Réel positif"]
mat.columns = ["Prédit négatif", "Prédit positif"]
st.dataframe(mat, use_container_width=True)

st.subheader("Explorer les tweets")
f1, f2 = st.columns(2)
choix = f1.selectbox("Sentiment prédit", ["Tous", "Positif", "Négatif"])
erreurs = f2.checkbox("Seulement les erreurs du modèle")

view = sample.copy()
if choix == "Positif":
    view = view[view["prediction"] == 1]
elif choix == "Négatif":
    view = view[view["prediction"] == 0]
if erreurs:
    view = view[view["prediction"] != view["true_label"]]

view["Prédit"] = view["prediction"].map({1: "positif", 0: "négatif"})
view["Réel"] = view["true_label"].map({1: "positif", 0: "négatif"})
st.write(f"{len(view)} tweets affichés (échantillon aléatoire de 5 000)")
st.dataframe(view[["user", "text", "Prédit", "Réel", "ts"]], use_container_width=True, height=400)

st.info("La précision est un peu optimiste : le modèle a été entraîné sur 80 % de ces mêmes tweets.")