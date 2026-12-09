FROM localstack/localstack-pro

# Template CloudFormation (context compose = racine du projet)
COPY S3/cfn-quickstart-stack.yaml /opt/code/localstack/cfn-quickstart-stack.yaml

# Exécuté quand LocalStack est prêt (équivalent "après le start", pas un CMD)
COPY S3/deploy-cfn.sh /etc/localstack/init/ready.d/10-deploy-cfn.sh
RUN chmod +x /etc/localstack/init/ready.d/10-deploy-cfn.sh

# Pas de CMD ici : on garde celui de l'image (démarrage LocalStack).
# Un CMD awslocal ... remplacerait le serveur → même piège que multi-CMD Airflow.
