from textstat import textstat
from sentence_transformers import SentenceTransformer, util
from nltk import sent_tokenize
from bert_score import score 
import nltk
import os
import bert_score
nltk.download('punkt_tab', quiet=True)
model = SentenceTransformer("all-MiniLM-L6-v2", use_auth_token=False)

def evaluate_text(text_ref,gen_text):
    results = dict()

    results["FleschReadingEase"] = textstat.flesch_reading_ease(gen_text)
    results["GunningFogIndex"] = textstat.gunning_fog(gen_text)

    sentences = sent_tokenize(gen_text)
    if len(sentences) > 1:
        emb = model.encode(sentences, convert_to_tensor=True)
        sims = [float(util.cos_sim(emb[i], emb[i+1])) for i in range(len(sentences)-1)]
        results["Coherence"] = sum(sims) / len(sims)
    else:
        results["Coherence"] = 1.0  


    P, R, F1 = score(
        [gen_text],        # candidate (generated text)
        [text_ref],        # reference
        lang="en",
        model_type="distilbert-base-uncased"
    )

    results["BERTScore_Precision"] = float(P[0])
    results["BERTScore_Recall"] = float(R[0])
    results["BERTScore_F1"] = float(F1[0])

    return results

if __name__ =="__main__":
    script_dir = os.path.dirname(os.path.abspath(__file__))
    file_path1 = os.path.join(script_dir, "TOT_MOE_decay.txt")
    file_path2 = os.path.join(script_dir, "Simple.txt")
    file_path3 = os.path.join(script_dir, "ref.txt")
    
    file1 = open(file_path1,"r")
    gen1 = file1.read()
    file2 = open(file_path2,"r")
    gen2 = file2.read()
    file3 = open(file_path3,"r")
    ref = file3.read()
    print(evaluate_text(ref, gen1))
    print(evaluate_text(ref, gen2))