import sys
import time
import pandas as pd
from sklearn.feature_extraction.text import HashingVectorizer, TfidfTransformer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import accuracy_score, f1_score, roc_auc_score
from sklearn.model_selection import train_test_split

# Arguments : fraction des données (0.05 à 1.0) et chemin du CSV
fraction = float(sys.argv[1]) if len(sys.argv) > 1 else 1.0
path = sys.argv[2] if len(sys.argv) > 2 else r"C:\bigdata-sentiment\data\training.1600000.processed.noemoticon.csv"


def peak_mb():
    """Mémoire maximale utilisée par le programme, en Mo."""
    try:
        import psutil
        return psutil.Process().memory_info().peak_wset / 1e6      # Windows
    except Exception:
        try:
            import resource
            return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024   # Linux
        except Exception:
            return float("nan")


# 1. Lecture du CSV
t0 = time.time()
df = pd.read_csv(path, header=None, encoding="latin-1",
                 names=["target", "id", "date", "flag", "user", "text"],
                 usecols=["target", "text"])
if fraction < 1.0:
    df = df.sample(frac=fraction, random_state=42)
t_read = time.time() - t0

# 2. Nettoyage (même logique que le script Pig)
t0 = time.time()
s = df["text"].str.lower()
s = s.str.replace(r"https?://\S+|www\.\S+", "", regex=True)
s = s.str.replace(r"@\w+", "", regex=True)
s = s.str.replace(r"&\w+;", " ", regex=True)
s = s.str.replace(r"[^a-z0-9\s]", "", regex=True)
s = s.str.replace(r"\s+", " ", regex=True).str.strip()
df["text"] = s
df = df[df["text"].str.len() > 0].copy()
df["label"] = (df["target"] == 4).astype(int)
t_clean = time.time() - t0

# 3. Découpage 80 % / 20 %
train, test = train_test_split(df, test_size=0.2, random_state=42)

# 4. TF-IDF puis régression logistique (même principe que le pipeline Spark)
t0 = time.time()
hv = HashingVectorizer(n_features=1 << 18, alternate_sign=False,
                       stop_words="english", norm=None)
tfidf = TfidfTransformer()
X_train = tfidf.fit_transform(hv.transform(train["text"]))
X_test = tfidf.transform(hv.transform(test["text"]))
model = LogisticRegression(max_iter=20)
model.fit(X_train, train["label"])
t_fit = time.time() - t0

# 5. Évaluation
pred = model.predict(X_test)
proba = model.predict_proba(X_test)[:, 1]
acc = accuracy_score(test["label"], pred)
f1 = f1_score(test["label"], pred, average="weighted")
auc = roc_auc_score(test["label"], proba)

print("=== pandas + scikit-learn (une seule machine) ===")
print("Fraction des données      : %.2f" % fraction)
print("Tweets entraînement / test: %d / %d" % (len(train), len(test)))
print("Lecture du CSV            : %.1f s" % t_read)
print("Nettoyage                 : %.1f s" % t_clean)
print("TF-IDF + entraînement     : %.1f s" % t_fit)
print("Temps total               : %.1f s" % (t_read + t_clean + t_fit))
print("Mémoire maximale          : %.0f Mo" % peak_mb())
print("AUC %.4f | Accuracy %.4f | F1 %.4f" % (auc, acc, f1))