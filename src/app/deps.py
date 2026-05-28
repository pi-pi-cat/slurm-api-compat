from fastapi import Request


def get_repository(request: Request):
    return request.app.state.repository


def get_query_service(request: Request):
    return request.app.state.query_service


def get_metrics(request: Request):
    return request.app.state.metrics
