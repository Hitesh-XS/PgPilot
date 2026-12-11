from django.urls import path

from registry.views import ConfigView

urlpatterns = [
    path("api/v1/config", ConfigView.as_view(), name="config"),
]