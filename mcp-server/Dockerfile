FROM pathwaycom/pathway:slim-latest

# Set working directory
WORKDIR /app

# Copy requirements file and install dependencies
COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

# Copy the rest of the application code
COPY . .

#Expose ports
EXPOSE 8123

# Command to run the Pathway script
CMD [ "python", "./main.py" ]
#CMD [ "bash", "./test.sh" ]
