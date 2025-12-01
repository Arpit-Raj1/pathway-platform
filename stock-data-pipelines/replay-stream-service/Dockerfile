FROM pathwaycom/pathway:slim-latest

COPY requirements.txt ./
RUN pip install -r requirements.txt

COPY . .

WORKDIR . 

CMD ["python", "nse_replay.py"]
