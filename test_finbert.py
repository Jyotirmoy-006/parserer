from transformers import BertTokenizer, BertForSequenceClassification, pipeline
import os
import sys

# Mute warnings for a cleaner output
os.environ["TF_CPP_MIN_LOG_LEVEL"] = "3"

print("Downloading and loading FinBERT...")

# 1. Explicitly load the model and tokenizer first
model = BertForSequenceClassification.from_pretrained('yiyanghkust/finbert-tone', num_labels=3)
tokenizer = BertTokenizer.from_pretrained('yiyanghkust/finbert-tone')

# 2. Pass them into the pipeline
finbert = pipeline("sentiment-analysis", model=model, tokenizer=tokenizer)

print("Testing sentiment...\n")
test_headlines = [
    "Profits soar as company reports record high earnings.",
    "The market crashed today amid rising inflation fears.",
    "The CEO announced he will be stepping down next year.",
    "Company revenues were in line with expectations."
]

results = finbert(test_headlines)

for headline, result in zip(test_headlines, results):
    print(f"Headline: {headline}")
    print(f"Sentiment: {result['label']} (Score: {result['score']:.3f})\n")