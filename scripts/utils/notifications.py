
import smtplib
import requests
from email.mime.text import MIMEText
import logging

logger = logging.getLogger(__name__)

def send_slack_notification(webhook_url: str, message: str):
    """
    Envia uma notificação para o Slack.

    Args:
        webhook_url (str): URL do webhook do Slack.
        message (str): Mensagem a ser enviada.
    """
    logger.info("Enviando notificação para o Slack.")
    try:
        response = requests.post(webhook_url, json={'text': message}, timeout=10)
        response.raise_for_status()
        logger.info("Notificação do Slack enviada com sucesso.")
    except requests.exceptions.RequestException as e:
        logger.error(f"Erro ao enviar notificação para o Slack: {e}")

def send_email_notification(smtp_host: str, smtp_port: int, smtp_user: str, smtp_password: str, to_email: str, subject: str, message: str):
    """
    Envia uma notificação por e-mail.

    Args:
        smtp_host (str): Host do servidor SMTP.
        smtp_port (int): Porta do servidor SMTP.
        smtp_user (str): Usuário do SMTP.
        smtp_password (str): Senha do SMTP.
        to_email (str): E-mail do destinatário.
        subject (str): Assunto do e-mail.
        message (str): Corpo do e-mail.
    """
    logger.info(f"Enviando notificação por e-mail para: {to_email}")
    try:
        msg = MIMEText(message)
        msg['Subject'] = subject
        msg['From'] = smtp_user
        msg['To'] = to_email

        with smtplib.SMTP(smtp_host, smtp_port) as server:
            server.starttls()
            server.login(smtp_user, smtp_password)
            server.sendmail(smtp_user, [to_email], msg.as_string())
        logger.info("E-mail enviado com sucesso.")
    except Exception as e:
        logger.error(f"Erro ao enviar e-mail: {e}")
