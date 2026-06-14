"""URL routing for the connector worker service."""

from django.urls import include, path

urlpatterns = [
    path("", include("runtime.urls")),
]
