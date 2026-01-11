FROM node:20-alpine

WORKDIR /app

# Copiar arquivos de dependências
COPY package*.json ./

# Instalar dependências
RUN npm install --production

# Copiar código fonte
COPY src/ ./src/

# Comando para iniciar a aplicação
CMD ["npm", "start"]
