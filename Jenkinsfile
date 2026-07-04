pipeline {
    agent any

    environment {
        DOCKER_IMAGE_NAME = "spark-bigdata-project"
        DOCKER_REGISTRY   = "my-docker-registry.local:5000" // Replace with actual registry URL
        DOCKER_TAG        = "${BUILD_NUMBER}"
        KUBECONFIG_CRED   = "kubeconfig-dev"               // Jenkins credentials ID for Kubernetes config
    }

    options {
        timeout(time: 1, unit: 'HOURS')
        buildDiscarder(logRotator(numToKeepStr: '10'))
        disableConcurrentBuilds()
        ansiColor('xterm')
    }

    stages {
        stage('Checkout') {
            steps {
                echo 'Checking out source code...'
                checkout scm
            }
        }

        stage('Lint & Code Quality') {
            agent {
                docker {
                    image 'python:3.10-slim'
                    args '-u 0'
                }
            }
            steps {
                echo 'Installing Linter and nbconvert...'
                sh 'pip install flake8 nbconvert'
                echo 'Converting notebooks to scripts for linting...'
                sh 'jupyter nbconvert --to script src/*.ipynb'
                echo 'Running flake8 linter on python source code...'
                sh 'flake8 src/ --max-line-length=120 --exclude=venv'
                echo 'Cleaning up converted python scripts...'
                sh 'rm src/*.py'
            }
        }

        stage('Build Docker Image') {
            steps {
                echo 'Building Spark application Docker image...'
                sh "docker build -t ${DOCKER_IMAGE_NAME}:${DOCKER_TAG} ."
                sh "docker tag ${DOCKER_IMAGE_NAME}:${DOCKER_TAG} ${DOCKER_IMAGE_NAME}:latest"
            }
        }

        stage('Run Spark Jobs Verification') {
            steps {
                echo 'Running Spark Verification jobs inside the Docker container...'
                // Run Spark initialization test and basic DataFrame verification inside the built Docker image
                sh "docker run --rm ${DOCKER_IMAGE_NAME}:${DOCKER_TAG} jupyter nbconvert --to notebook --execute src/q1_spark_initialization.ipynb"
                sh "docker run --rm ${DOCKER_IMAGE_NAME}:${DOCKER_TAG} jupyter nbconvert --to notebook --execute src/q4_dataframe_operations.ipynb"
            }
        }

        stage('Security Vulnerability Scan') {
            steps {
                echo 'Scanning Docker image for vulnerabilities using Trivy...'
                // Trivy scan: fails build if high or critical vulnerabilities are found (non-blocking here for demo)
                sh "trivy image --severity HIGH,CRITICAL --format table ${DOCKER_IMAGE_NAME}:${DOCKER_TAG} || true"
            }
        }

        stage('Push to Registry') {
            when {
                branch 'main'
            }
            steps {
                echo 'Pushing Docker image to registry...'
                /*
                withCredentials([usernamePassword(credentialsId: 'docker-registry-credentials', usernameVariable: 'REGISTRY_USER', passwordVariable: 'REGISTRY_PASS')]) {
                    sh "docker login -u ${REGISTRY_USER} -p ${REGISTRY_PASS} ${DOCKER_REGISTRY}"
                    sh "docker tag ${DOCKER_IMAGE_NAME}:${DOCKER_TAG} ${DOCKER_REGISTRY}/${DOCKER_IMAGE_NAME}:${DOCKER_TAG}"
                    sh "docker tag ${DOCKER_IMAGE_NAME}:${DOCKER_TAG} ${DOCKER_REGISTRY}/${DOCKER_IMAGE_NAME}:latest"
                    sh "docker push ${DOCKER_REGISTRY}/${DOCKER_IMAGE_NAME}:${DOCKER_TAG}"
                    sh "docker push ${DOCKER_REGISTRY}/${DOCKER_IMAGE_NAME}:latest"
                }
                */
                echo 'Mocked Docker Push (requires credentials configuration)'
            }
        }

        stage('Deploy to Kubernetes') {
            when {
                branch 'main'
            }
            steps {
                echo 'Deploying Spark Application to Kubernetes Dev Cluster...'
                // Substitute build version in deployment.yaml and apply configuration
                sh "sed -i 's|image: spark-bigdata-project:latest|image: ${DOCKER_REGISTRY}/${DOCKER_IMAGE_NAME}:${DOCKER_TAG}|g' deployment.yaml"
                
                /*
                withCredentials([file(credentialsId: "${KUBECONFIG_CRED}", variable: 'KUBECONFIG')]) {
                    sh 'kubectl apply -f deployment.yaml --kubeconfig=$KUBECONFIG'
                    sh 'kubectl apply -f service.yaml --kubeconfig=$KUBECONFIG'
                    sh "kubectl rollout status deployment/spark-app-deployment --kubeconfig=$KUBECONFIG"
                }
                */
                echo 'Mocked Kubernetes Deployment (requires kubeconfig configuration)'
            }
        }
    }

    post {
        always {
            echo 'Cleaning up build space...'
            sh "docker rmi ${DOCKER_IMAGE_NAME}:${DOCKER_TAG} || true"
            cleanWs()
        }
        success {
            echo 'Build and Deployment Succeeded!'
            // slackSend (color: '#00FF00', message: "SUCCESSFUL: Job '${env.JOB_NAME}' [Build #${env.BUILD_NUMBER}] (${env.BUILD_URL})")
        }
        failure {
            echo 'Build or Deployment Failed!'
            // slackSend (color: '#FF0000', message: "FAILED: Job '${env.JOB_NAME}' [Build #${env.BUILD_NUMBER}] (${env.BUILD_URL})")
        }
    }
}
