FROM pathwaycom/pathway:latest

COPY requirements.txt ./
RUN pip install -r requirements.txt

COPY . .

WORKDIR . 

CMD ["python", "main.py"]
