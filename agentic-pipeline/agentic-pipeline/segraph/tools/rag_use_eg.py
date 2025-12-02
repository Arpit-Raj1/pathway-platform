import requests

query = "TCS AI projects 2025"
response = requests.post(
    "http://localhost:8011/query",
    json={"messages": query}
)
context_docs = response.json()
print(context_docs)
context_text = "\n\n".join(doc["text"] for doc in context_docs)
print(context_text)