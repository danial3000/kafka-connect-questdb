# Use an official, lightweight Python base image
FROM python:3.12-slim

# Set working directory
WORKDIR /app

# Copy only requirements.txt first to utilize Docker layer caching
COPY requirements.txt ./

# Install dependencies (cache-friendly)
RUN pip install --no-cache-dir -r requirements.txt

# Now copy the rest of your application code
COPY . .

# Specify the default command to run your Python file
CMD ["python", "app.py"]

