FROM python:3.11

RUN apt-get update && \
    apt-get install -y python3 python3-pip qemu-kvm libvirt-daemon-system && \
    apt-get clean && rm -rf /var/lib/apt/lists/*




COPY requirements.txt ./
RUN pip install -r requirements.txt

COPY . .

EXPOSE 6767

WORKDIR . 

RUN chmod +x firecracker
RUN chmod 777 firecracker
RUN mkdir -p /tmp/sockets

CMD ["python", "main.py"]
