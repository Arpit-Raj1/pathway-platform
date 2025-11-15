FROM pathwaycom/pathway:slim-latest

WORKDIR /app

COPY requirements.txt ./

# RUN apt-get update && apt-get install -y libgl1 libglib2.0-0

RUN pip install --no-cache-dir -r requirements.txt

COPY . .

CMD [ "python", "./main.py" ]
