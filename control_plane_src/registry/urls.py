from django.urls import path
from . import views

urlpatterns = [
    path("api/config/", views.config, name="config"),
]